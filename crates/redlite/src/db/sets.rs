//! Set Operations
//!
//! This module implements Redis set commands: SADD, SREM, SMEMBERS, SISMEMBER,
//! SCARD, SPOP, SRANDMEMBER, SDIFF, SINTER, SUNION, SMOVE, SDIFFSTORE,
//! SINTERSTORE, SUNIONSTORE, SSCAN.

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

        let key_id: i64 = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        )?;

        Ok(key_id)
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

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;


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

    /// SMEMBERS key - get all members of set
    pub fn smembers(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_set_key_id(&conn, key)? {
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

        // Delete popped members
        for rowid in &rowids {
            conn.execute("DELETE FROM sets WHERE rowid = ?1", params![rowid])?;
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
            // With negative count, we may need to return duplicates
            // Get all members and sample with replacement
            let mut stmt = conn.prepare("SELECT member FROM sets WHERE key_id = ?1")?;
            let rows = stmt.query_map(params![key_id], |row| row.get::<_, Vec<u8>>(0))?;

            let all_members: Vec<Vec<u8>> = rows.filter_map(|r| r.ok()).collect();

            if all_members.is_empty() {
                return Ok(vec![]);
            }

            // Sample with replacement using random indices
            let mut results = Vec::new();
            for _ in 0..limit {
                // Use a simple random selection by querying with RANDOM() each time
                let member: Vec<u8> = conn.query_row(
                    "SELECT member FROM sets WHERE key_id = ?1 ORDER BY RANDOM() LIMIT 1",
                    params![key_id],
                    |row| row.get(0),
                )?;
                results.push(member);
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

    /// SDIFF key [key ...] - return members in first set but not in subsequent sets
    pub fn sdiff(&self, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        // Get members of first set
        let mut result = self.smembers(keys[0])?;

        // Remove members that exist in subsequent sets
        for key in &keys[1..] {
            let other_members = self.smembers(key)?;
            result.retain(|m| !other_members.contains(m));
        }

        Ok(result)
    }

    /// SINTER key [key ...] - return intersection of all sets
    pub fn sinter(&self, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        // Get members of first set
        let mut result = self.smembers(keys[0])?;

        // Keep only members that exist in all subsequent sets
        for key in &keys[1..] {
            let other_members = self.smembers(key)?;
            result.retain(|m| other_members.contains(m));
        }

        Ok(result)
    }

    /// SUNION key [key ...] - return union of all sets
    pub fn sunion(&self, keys: &[&str]) -> Result<Vec<Vec<u8>>> {
        let mut result: Vec<Vec<u8>> = Vec::new();

        for key in keys {
            let members = self.smembers(key)?;
            for member in members {
                if !result.contains(&member) {
                    result.push(member);
                }
            }
        }

        Ok(result)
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
    }

    /// SDIFFSTORE destination key [key ...] - compute set difference and store result
    /// Returns: number of elements in resulting set
    pub fn sdiffstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        // Compute the difference
        let diff_result = self.sdiff(keys)?;

        // Clear destination if it exists (separate lock scopes to avoid deadlock)
        let dest_key_id_opt = {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            self.get_set_key_id(&conn, destination)?
        };

        if let Some(dest_key_id) = dest_key_id_opt {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DELETE FROM sets WHERE key_id = ?1", params![dest_key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![dest_key_id])?;
        }

        // If result is empty, delete destination and return 0
        if diff_result.is_empty() {
            return Ok(0);
        }

        // Store the result in destination
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let dest_key_id = self.get_or_create_set_key(&conn, destination)?;

        for member in &diff_result {
            conn.execute(
                "INSERT INTO sets (key_id, member) VALUES (?1, ?2)",
                params![dest_key_id, member],
            )?;
        }

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(diff_result.len() as i64)
    }

    /// SINTERSTORE destination key [key ...] - compute set intersection and store result
    /// Returns: number of elements in resulting set
    pub fn sinterstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        // Compute the intersection
        let inter_result = self.sinter(keys)?;

        // Clear destination if it exists (separate lock scopes to avoid deadlock)
        let dest_key_id_opt = {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            self.get_set_key_id(&conn, destination)?
        };

        if let Some(dest_key_id) = dest_key_id_opt {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DELETE FROM sets WHERE key_id = ?1", params![dest_key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![dest_key_id])?;
        }

        // If result is empty, delete destination and return 0
        if inter_result.is_empty() {
            return Ok(0);
        }

        // Store the result in destination
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let dest_key_id = self.get_or_create_set_key(&conn, destination)?;

        for member in &inter_result {
            conn.execute(
                "INSERT INTO sets (key_id, member) VALUES (?1, ?2)",
                params![dest_key_id, member],
            )?;
        }

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(inter_result.len() as i64)
    }

    /// SUNIONSTORE destination key [key ...] - compute set union and store result
    /// Returns: number of elements in resulting set
    pub fn sunionstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        // Compute the union
        let union_result = self.sunion(keys)?;

        // Clear destination if it exists (separate lock scopes to avoid deadlock)
        let dest_key_id_opt = {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            self.get_set_key_id(&conn, destination)?
        };

        if let Some(dest_key_id) = dest_key_id_opt {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DELETE FROM sets WHERE key_id = ?1", params![dest_key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![dest_key_id])?;
        }

        // If result is empty, delete destination and return 0
        if union_result.is_empty() {
            return Ok(0);
        }

        // Store the result in destination
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let dest_key_id = self.get_or_create_set_key(&conn, destination)?;

        for member in &union_result {
            conn.execute(
                "INSERT INTO sets (key_id, member) VALUES (?1, ?2)",
                params![dest_key_id, member],
            )?;
        }

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(union_result.len() as i64)
    }

    /// SINTERCARD numkeys key [key ...] [LIMIT limit]
    pub fn sintercard(&self, keys: &[&str], limit: Option<usize>) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }
        let intersection = self.sinter(keys)?;
        let count = match limit {
            Some(0) | None => intersection.len(),
            Some(lim) => intersection.len().min(lim),
        };
        Ok(count as i64)
    }
}
