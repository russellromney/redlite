//! Set Operations
//!
//! This module implements Redis set commands: SADD, SREM, SMEMBERS, SISMEMBER,
//! SCARD, SPOP, SRANDMEMBER, SDIFF, SINTER, SUNION, SMOVE, SDIFFSTORE,
//! SINTERSTORE, SUNIONSTORE, SSCAN, SMISMEMBER, SINTERCARD.

use std::collections::HashSet;

use rusqlite::{params, Connection};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::KeyType;

impl Db {
    // --- Session 8: Set operations ---

    /// Helper to create a new set key
    fn create_set_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, created_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?4, 1)",
            params![db, key, KeyType::Set as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    /// Get or create a set key, returns key_id
    fn get_or_create_set_key(&self, conn: &Connection, key: &str) -> Result<i64> {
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
                        return self.create_set_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::Set as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_set_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Get set key_id if it exists and is valid
    pub(super) fn get_set_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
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
                if key_type != KeyType::Set as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// SADD key member [member ...] - add members to set, returns count of new members added
    pub fn sadd(&self, key: &str, members: &[&[u8]]) -> Result<i64> {
        if members.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_set_key(&conn, key)?;

        // Deduplicate members (Redis behavior: duplicates in single SADD are counted once)
        let mut seen = std::collections::HashSet::new();
        let deduped: Vec<&[u8]> = members
            .iter()
            .filter(|m| seen.insert(m.to_vec()))
            .copied()
            .collect();

        // Count existing members (using deduplicated list)
        let placeholders: Vec<String> = (0..deduped.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let count_sql = format!(
            "SELECT COUNT(*) FROM sets WHERE key_id = ?1 AND member IN ({})",
            in_clause
        );

        let mut count_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(deduped.len() + 1);
        count_params.push(Box::new(key_id));
        for member in &deduped {
            count_params.push(Box::new(member.to_vec()));
        }
        let count_refs: Vec<&dyn rusqlite::ToSql> = count_params.iter().map(|b| b.as_ref()).collect();

        let existing_count: i64 = conn
            .query_row(&count_sql, count_refs.as_slice(), |row| row.get(0))
            .unwrap_or(0);

        // Batch insert all members using multi-row INSERT
        if !deduped.is_empty() {
            let values_clause: Vec<String> = (0..deduped.len())
                .map(|i| format!("(?1, ?{})", i + 2))
                .collect();
            let insert_sql = format!(
                "INSERT OR IGNORE INTO sets (key_id, member) VALUES {}",
                values_clause.join(", ")
            );

            let mut insert_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(deduped.len() + 1);
            insert_params.push(Box::new(key_id));
            for member in &deduped {
                insert_params.push(Box::new(member.to_vec()));
            }
            let insert_refs: Vec<&dyn rusqlite::ToSql> = insert_params.iter().map(|b| b.as_ref()).collect();

            conn.execute(&insert_sql, insert_refs.as_slice())?;
        }

        let added = deduped.len() as i64 - existing_count;

        // Only update timestamp if something actually changed
        if added > 0 {
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(added)
    }

    /// SREM key member [member ...] - remove members from set, returns count removed
    pub fn srem(&self, key: &str, members: &[&[u8]]) -> Result<i64> {
        if members.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        // Batch optimization: single DELETE with IN clause
        let placeholders: Vec<String> = (0..members.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let delete_sql = format!(
            "DELETE FROM sets WHERE key_id = ?1 AND member IN ({})",
            in_clause
        );

        // Build params: [key_id, member1, member2, ...]
        let mut delete_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(members.len() + 1);
        delete_params.push(Box::new(key_id));
        for member in members {
            delete_params.push(Box::new(member.to_vec()));
        }
        let delete_refs: Vec<&dyn rusqlite::ToSql> = delete_params.iter().map(|b| b.as_ref()).collect();

        let removed = conn.execute(&delete_sql, delete_refs.as_slice())? as i64;

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sets WHERE key_id = ?1",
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

    /// Inner version of SMEMBERS that operates on an already-locked connection
    fn smembers_inner(&self, conn: &Connection, key: &str) -> Result<Vec<Vec<u8>>> {
        let key_id = match self.get_set_key_id(conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let mut stmt = conn.prepare("SELECT member FROM sets WHERE key_id = ?1")?;
        let rows = stmt.query_map(params![key_id], |row| row.get::<_, Vec<u8>>(0))?;

        let mut members = Vec::new();
        for row in rows {
            members.push(row?);
        }

        Ok(members)
    }

    /// SMEMBERS key - get all members of set
    pub fn smembers(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        self.smembers_inner(&conn, key)
    }

    /// SISMEMBER key member - check if member exists in set (returns true/false)
    pub fn sismember(&self, key: &str, member: &[u8]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM sets WHERE key_id = ?1 AND member = ?2",
                params![key_id, member],
                |_| Ok(true),
            )
            .unwrap_or(false);

        Ok(exists)
    }

    /// SMISMEMBER key member [member ...] - batch check membership for multiple members
    pub fn smismember(&self, key: &str, members: &[&[u8]]) -> Result<Vec<bool>> {
        if members.is_empty() {
            return Ok(vec![]);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![false; members.len()]),
        };

        // Query all at once
        let placeholders: Vec<String> = (0..members.len()).map(|i| format!("?{}", i + 2)).collect();
        let sql = format!(
            "SELECT member FROM sets WHERE key_id = ?1 AND member IN ({})",
            placeholders.join(", ")
        );

        let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(members.len() + 1);
        params_vec.push(Box::new(key_id));
        for member in members {
            params_vec.push(Box::new(member.to_vec()));
        }
        let refs: Vec<&dyn rusqlite::ToSql> = params_vec.iter().map(|b| b.as_ref()).collect();

        let mut stmt = conn.prepare(&sql)?;
        let found: HashSet<Vec<u8>> = stmt
            .query_map(refs.as_slice(), |row| row.get::<_, Vec<u8>>(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(members.iter().map(|m| found.contains(*m)).collect())
    }

    /// SCARD key - get cardinality (number of members) of set
    pub fn scard(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// SPOP key [count] - remove and return random member(s)
    pub fn spop(&self, key: &str, count: Option<usize>) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let count = count.unwrap_or(1);

        // Get random members using SQLite's RANDOM()
        let mut stmt = conn.prepare(
            "SELECT rowid, member FROM sets WHERE key_id = ?1 ORDER BY RANDOM() LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![key_id, count as i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let mut results = Vec::new();
        let mut rowids = Vec::new();
        for row in rows {
            let (rowid, member) = row?;
            rowids.push(rowid);
            results.push(member);
        }
        drop(stmt);

        // Batch delete popped members
        if !rowids.is_empty() {
            let placeholders: Vec<String> = (0..rowids.len()).map(|i| format!("?{}", i + 1)).collect();
            let delete_sql = format!("DELETE FROM sets WHERE rowid IN ({})", placeholders.join(", "));
            let delete_params: Vec<Box<dyn rusqlite::ToSql>> =
                rowids.iter().map(|r| Box::new(*r) as Box<dyn rusqlite::ToSql>).collect();
            let delete_refs: Vec<&dyn rusqlite::ToSql> =
                delete_params.iter().map(|b| b.as_ref()).collect();
            conn.execute(&delete_sql, delete_refs.as_slice())?;
        }

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else if !results.is_empty() {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(results)
    }

    /// SRANDMEMBER key [count] - get random member(s) without removing
    pub fn srandmember(&self, key: &str, count: Option<i64>) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Handle count semantics:
        // - No count: return single element
        // - Positive count: return up to count distinct elements
        // - Negative count: return |count| elements (may repeat)
        let count = count.unwrap_or(1);
        let allow_repeats = count < 0;
        let limit = count.abs();

        if allow_repeats {
            // Load all members once, then sample with replacement
            let mut stmt = conn.prepare("SELECT member FROM sets WHERE key_id = ?1")?;
            let all_members: Vec<Vec<u8>> = stmt
                .query_map(params![key_id], |row| row.get::<_, Vec<u8>>(0))?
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
                results.push(all_members[idx as usize].clone());
            }
            Ok(results)
        } else {
            // Positive count: distinct elements
            let mut stmt = conn
                .prepare("SELECT member FROM sets WHERE key_id = ?1 ORDER BY RANDOM() LIMIT ?2")?;
            let rows = stmt.query_map(params![key_id, limit], |row| row.get::<_, Vec<u8>>(0))?;

            let mut results = Vec::new();
            for row in rows {
                results.push(row?);
            }
            Ok(results)
        }
    }

    /// Inner SDIFF - operates on already-locked connection, uses HashSet for O(1) lookups
    fn sdiff_inner(&self, conn: &Connection, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        let mut result: HashSet<Vec<u8>> = self.smembers_inner(conn, keys[0])?.into_iter().collect();

        for key in &keys[1..] {
            let other: HashSet<Vec<u8>> = self.smembers_inner(conn, key)?.into_iter().collect();
            result.retain(|m| !other.contains(m));
        }

        Ok(result.into_iter().collect())
    }

    /// SDIFF key [key ...] - return members in first set but not in subsequent sets
    pub fn sdiff(&self, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        self.sdiff_inner(&conn, keys)
    }

    /// Inner SINTER - operates on already-locked connection, uses HashSet for O(1) lookups
    fn sinter_inner(&self, conn: &Connection, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        let mut result: HashSet<Vec<u8>> = self.smembers_inner(conn, keys[0])?.into_iter().collect();

        for key in &keys[1..] {
            let other: HashSet<Vec<u8>> = self.smembers_inner(conn, key)?.into_iter().collect();
            result.retain(|m| other.contains(m));
        }

        Ok(result.into_iter().collect())
    }

    /// SINTER key [key ...] - return intersection of all sets
    pub fn sinter(&self, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        self.sinter_inner(&conn, keys)
    }

    /// Inner SUNION - operates on already-locked connection, uses HashSet for O(1) dedup
    fn sunion_inner(&self, conn: &Connection, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        let mut result: HashSet<Vec<u8>> = HashSet::new();

        for key in keys {
            let members = self.smembers_inner(conn, key)?;
            result.extend(members);
        }

        Ok(result.into_iter().collect())
    }

    /// SUNION key [key ...] - return union of all sets
    pub fn sunion(&self, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        self.sunion_inner(&conn, keys)
    }

    /// SMOVE source destination member - atomically move member from source to destination
    /// Returns: 1 if member was moved, 0 if member not in source or source doesn't exist
    pub fn smove(&self, source: &str, destination: &str, member: &[u8]) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get source set key_id
        let source_key_id = match self.get_set_key_id(&conn, source)? {
            Some(id) => id,
            None => return Ok(0), // Source doesn't exist
        };

        // Check if member exists in source
        let mut stmt =
            conn.prepare("SELECT 1 FROM sets WHERE key_id = ?1 AND member = ?2 LIMIT 1")?;
        let exists: std::result::Result<i32, _> =
            stmt.query_row(params![source_key_id, member], |_| Ok(1));

        if exists.is_err() {
            return Ok(0); // Member not in source
        }
        drop(stmt);

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            // Get or create destination set key_id
            let dest_key_id = self.get_or_create_set_key(&conn, destination)?;

            // Remove from source
            conn.execute(
                "DELETE FROM sets WHERE key_id = ?1 AND member = ?2",
                params![source_key_id, member],
            )?;

            // Add to destination (using INSERT OR IGNORE to avoid duplicate if already exists)
            conn.execute(
                "INSERT OR IGNORE INTO sets (key_id, member) VALUES (?1, ?2)",
                params![dest_key_id, member],
            )?;

            // Clean up empty source set
            let remaining: i64 = conn.query_row(
                "SELECT COUNT(*) FROM sets WHERE key_id = ?1",
                params![source_key_id],
                |row| row.get(0),
            )?;

            if remaining == 0 {
                conn.execute("DELETE FROM keys WHERE id = ?1", params![source_key_id])?;
            } else {
                // Update source timestamp
                let now = Self::now_ms();
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, source_key_id],
                )?;
            }

            // Update destination timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, dest_key_id],
            )?;

            Ok(1)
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

    /// Helper to store set members into a destination key (used by *STORE operations)
    /// Assumes conn is already locked and destination has been cleared.
    fn store_set_members(&self, conn: &Connection, destination: &str, members: &[Vec<u8>]) -> Result<i64> {
        if members.is_empty() {
            return Ok(0);
        }

        let dest_key_id = self.get_or_create_set_key(conn, destination)?;

        for member in members {
            conn.execute(
                "INSERT INTO sets (key_id, member) VALUES (?1, ?2)",
                params![dest_key_id, member],
            )?;
        }

        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(members.len() as i64)
    }

    /// Helper to clear a destination set key if it exists.
    /// Assumes conn is already locked.
    fn clear_set_destination(&self, conn: &Connection, destination: &str) -> Result<()> {
        if let Some(dest_key_id) = self.get_set_key_id(conn, destination)? {
            conn.execute("DELETE FROM sets WHERE key_id = ?1", params![dest_key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![dest_key_id])?;
        }
        Ok(())
    }

    /// SDIFFSTORE destination key [key ...] - compute set difference and store result
    /// Returns: number of elements in resulting set
    pub fn sdiffstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let diff_result = self.sdiff_inner(&conn, keys)?;

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            self.clear_set_destination(&conn, destination)?;
            self.store_set_members(&conn, destination, &diff_result)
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

    /// SINTERSTORE destination key [key ...] - compute set intersection and store result
    /// Returns: number of elements in resulting set
    pub fn sinterstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let inter_result = self.sinter_inner(&conn, keys)?;

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            self.clear_set_destination(&conn, destination)?;
            self.store_set_members(&conn, destination, &inter_result)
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

    /// SUNIONSTORE destination key [key ...] - compute set union and store result
    /// Returns: number of elements in resulting set
    pub fn sunionstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let union_result = self.sunion_inner(&conn, keys)?;

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            self.clear_set_destination(&conn, destination)?;
            self.store_set_members(&conn, destination, &union_result)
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

    /// SINTERCARD numkeys key [key ...] [LIMIT limit]
    pub fn sintercard(&self, keys: &[&str], limit: Option<usize>) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let intersection = self.sinter_inner(&conn, keys)?;
        let count = match limit {
            Some(0) | None => intersection.len(),
            Some(lim) => intersection.len().min(lim),
        };
        Ok(count as i64)
    }
}
