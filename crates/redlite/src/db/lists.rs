//! List Operations
//!
//! This module implements Redis list commands: LPUSH, RPUSH, LPUSHX, RPUSHX,
//! LPOP, RPOP, LLEN, LRANGE, LINDEX, LSET, LTRIM, LREM, LINSERT, LPOS, LMOVE.

use rusqlite::{params, Connection};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::{KeyType, ListDirection};

impl Db {
    // --- Session 7: List Operations ---

    /// Gap size for list positioning (allows efficient inserts without reindexing)
    const LIST_GAP: i64 = 1_000_000;

    /// Threshold for triggering rebalance (90% of i64 range)
    const LIST_POS_MIN_THRESHOLD: i64 = i64::MIN / 10 * 9; // -8_301_034_833_169_298_227
    const LIST_POS_MAX_THRESHOLD: i64 = i64::MAX / 10 * 9; // 8_301_034_833_169_298_227

    /// Rebalance list positions to prevent overflow
    /// Reassigns all positions starting from 0 with fresh gaps
    fn rebalance_list(&self, conn: &Connection, key_id: i64) -> Result<()> {
        // Get all values in order
        let mut stmt =
            conn.prepare("SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
        let rows = stmt.query_map(params![key_id], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let items: Vec<(i64, Vec<u8>)> = rows.filter_map(|r| r.ok()).collect();

        if items.is_empty() {
            return Ok(());
        }

        // Delete all existing entries
        conn.execute("DELETE FROM lists WHERE key_id = ?1", params![key_id])?;

        // Reinsert with fresh positions starting from LIST_GAP
        for (i, (_, value)) in items.iter().enumerate() {
            let new_pos = ((i as i64) + 1) * Self::LIST_GAP;
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, new_pos, value],
            )?;
        }

        Ok(())
    }

    /// Helper to get or create a list key, returns key_id
    fn get_or_create_list_key(&self, conn: &Connection, key: &str) -> Result<i64> {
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
                        return self.create_list_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::List as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_list_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    fn create_list_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::List as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    /// Helper to get list key_id if it exists and is not expired
    pub(super) fn get_list_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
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
                if key_type != KeyType::List as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// LPUSH key element [element ...] - prepend elements to list, returns length
    pub fn lpush(&self, key: &str, values: &[&[u8]]) -> Result<i64> {
        if values.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_list_key(&conn, key)?;

        // Get current min position (or start at LIST_GAP if empty)
        let mut min_pos: i64 = conn
            .query_row(
                "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap_or(None)
            .unwrap_or(Self::LIST_GAP);

        // Check if we would overflow - rebalance if needed
        let new_min = min_pos.saturating_sub((values.len() as i64) * Self::LIST_GAP);
        if new_min < Self::LIST_POS_MIN_THRESHOLD {
            self.rebalance_list(&conn, key_id)?;
            // Get fresh min position after rebalance
            min_pos = conn
                .query_row(
                    "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap_or(None)
                .unwrap_or(Self::LIST_GAP);
        }

        // Insert values in reverse order (so first value ends up at head)
        for (i, value) in values.iter().enumerate() {
            let pos = min_pos - ((i as i64 + 1) * Self::LIST_GAP);
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, pos, value],
            )?;
        }

        // Get and return new length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release lock before async notification
        drop(conn);

        // Record history for LPUSH operation
        let _ = self.record_history(self.selected_db, key, "LPUSH", None);

        // Notify waiting readers in server mode
        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }


        Ok(length)
    }

    /// RPUSH key element [element ...] - append elements to list, returns length
    pub fn rpush(&self, key: &str, values: &[&[u8]]) -> Result<i64> {
        if values.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_list_key(&conn, key)?;

        // Get current max position (or start at 0 if empty)
        let mut max_pos: i64 = conn
            .query_row(
                "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap_or(None)
            .unwrap_or(0);

        // Check if we would overflow - rebalance if needed
        let new_max = max_pos.saturating_add((values.len() as i64) * Self::LIST_GAP);
        if new_max > Self::LIST_POS_MAX_THRESHOLD {
            self.rebalance_list(&conn, key_id)?;
            // Get fresh max position after rebalance
            max_pos = conn
                .query_row(
                    "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap_or(None)
                .unwrap_or(0);
        }

        // Insert values in order
        for (i, value) in values.iter().enumerate() {
            let pos = max_pos + ((i as i64 + 1) * Self::LIST_GAP);
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, pos, value],
            )?;
        }

        // Get and return new length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release lock before async notification
        drop(conn);

        // Record history for RPUSH operation
        let _ = self.record_history(self.selected_db, key, "RPUSH", None);

        // Notify waiting readers in server mode
        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }


        Ok(length)
    }

    /// LPUSHX key element [element ...] - prepend elements only if list exists
    pub fn lpushx(&self, key: &str, values: &[&[u8]]) -> Result<i64> {
        if values.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Only proceed if list exists
        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        // Get current min position (or start at LIST_GAP if empty)
        let mut min_pos: i64 = conn
            .query_row(
                "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap_or(None)
            .unwrap_or(Self::LIST_GAP);

        // Check if we would overflow - rebalance if needed
        let new_min = min_pos.saturating_sub((values.len() as i64) * Self::LIST_GAP);
        if new_min < Self::LIST_POS_MIN_THRESHOLD {
            self.rebalance_list(&conn, key_id)?;
            min_pos = conn
                .query_row(
                    "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap_or(None)
                .unwrap_or(Self::LIST_GAP);
        }

        // Insert values in reverse order
        for (i, value) in values.iter().enumerate() {
            let pos = min_pos - ((i as i64 + 1) * Self::LIST_GAP);
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, pos, value],
            )?;
        }

        // Get and return new length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        drop(conn);
        let _ = self.record_history(self.selected_db, key, "LPUSHX", None);

        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }

        Ok(length)
    }

    /// RPUSHX key element [element ...] - append elements only if list exists
    pub fn rpushx(&self, key: &str, values: &[&[u8]]) -> Result<i64> {
        if values.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Only proceed if list exists
        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        // Get current max position (or start at 0 if empty)
        let mut max_pos: i64 = conn
            .query_row(
                "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap_or(None)
            .unwrap_or(0);

        // Check if we would overflow - rebalance if needed
        let new_max = max_pos.saturating_add((values.len() as i64) * Self::LIST_GAP);
        if new_max > Self::LIST_POS_MAX_THRESHOLD {
            self.rebalance_list(&conn, key_id)?;
            max_pos = conn
                .query_row(
                    "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .unwrap_or(None)
                .unwrap_or(0);
        }

        // Insert values in order
        for (i, value) in values.iter().enumerate() {
            let pos = max_pos + ((i as i64 + 1) * Self::LIST_GAP);
            conn.execute(
                "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                params![key_id, pos, value],
            )?;
        }

        // Get and return new length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        drop(conn);
        let _ = self.record_history(self.selected_db, key, "RPUSHX", None);

        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }

        Ok(length)
    }

    /// LPOS key element [RANK rank] [COUNT count] [MAXLEN maxlen]
    /// Find position of element in list. Returns first matching index, or None if not found.
    pub fn lpos(
        &self,
        key: &str,
        element: &[u8],
        rank: Option<i64>,
        count: Option<usize>,
        maxlen: Option<usize>,
    ) -> Result<Vec<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let rank = rank.unwrap_or(1);
        let count = count.unwrap_or(1);

        // Determine scan direction and starting point
        let (order, skip_count) = if rank > 0 {
            ("ASC", (rank - 1) as usize)
        } else {
            ("DESC", (-rank - 1) as usize)
        };

        // Build query with optional maxlen limit
        let sql = if let Some(_max) = maxlen {
            format!(
                "SELECT pos, value, (ROW_NUMBER() OVER (ORDER BY pos {})) - 1 as idx
                 FROM lists WHERE key_id = ?1 ORDER BY pos {} LIMIT ?2",
                order, order
            )
        } else {
            format!(
                "SELECT pos, value, (ROW_NUMBER() OVER (ORDER BY pos {})) - 1 as idx
                 FROM lists WHERE key_id = ?1 ORDER BY pos {}",
                order, order
            )
        };

        let process_rows = |stmt: &mut rusqlite::Statement| -> Result<Vec<i64>> {
            let mut rows = if let Some(max) = maxlen {
                stmt.query(params![key_id, max as i64])?
            } else {
                stmt.query(params![key_id])?
            };

            let mut results = Vec::new();
            let mut found = 0;
            let mut skipped = 0;

            while let Some(row) = rows.next()? {
                let value: Vec<u8> = row.get(1)?;
                let idx: i64 = row.get(2)?;

                if value == element {
                    if skipped < skip_count {
                        skipped += 1;
                    } else {
                        // For negative rank, we need the absolute index from the start
                        let actual_idx = if rank < 0 {
                            // We scanned from end, but idx is the offset from end
                            // Need to get actual count and compute
                            idx
                        } else {
                            idx
                        };
                        results.push(actual_idx);
                        found += 1;
                        // count == 0 means return ALL matches (Redis behavior)
                        if count > 0 && found >= count {
                            break;
                        }
                    }
                }
            }
            Ok(results)
        };

        let mut stmt = conn.prepare(&sql)?;
        let indices = process_rows(&mut stmt)?;

        // If we scanned from end (negative rank), we need to convert indices
        if rank < 0 && !indices.is_empty() {
            let total: i64 = conn.query_row(
                "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?;
            return Ok(indices.into_iter().map(|i| total - 1 - i).collect());
        }

        Ok(indices)
    }

    /// LMOVE source destination LEFT|RIGHT LEFT|RIGHT
    /// Atomically pop from source and push to destination
    pub fn lmove(
        &self,
        source: &str,
        destination: &str,
        wherefrom: ListDirection,
        whereto: ListDirection,
    ) -> Result<Option<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get source key_id
        let src_key_id = match self.get_list_key_id(&conn, source)? {
            Some(id) => id,
            None => return Ok(None),
        };

        // Pop element from source
        let element = match wherefrom {
            ListDirection::Left => {
                // Get leftmost element
                let result: std::result::Result<(i64, Vec<u8>), _> = conn.query_row(
                    "SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT 1",
                    params![src_key_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                );
                match result {
                    Ok((pos, value)) => {
                        conn.execute(
                            "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                            params![src_key_id, pos],
                        )?;
                        Some(value)
                    }
                    Err(rusqlite::Error::QueryReturnedNoRows) => None,
                    Err(e) => return Err(e.into()),
                }
            }
            ListDirection::Right => {
                // Get rightmost element
                let result: std::result::Result<(i64, Vec<u8>), _> = conn.query_row(
                    "SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos DESC LIMIT 1",
                    params![src_key_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                );
                match result {
                    Ok((pos, value)) => {
                        conn.execute(
                            "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                            params![src_key_id, pos],
                        )?;
                        Some(value)
                    }
                    Err(rusqlite::Error::QueryReturnedNoRows) => None,
                    Err(e) => return Err(e.into()),
                }
            }
        };

        let element = match element {
            Some(e) => e,
            None => return Ok(None),
        };

        // Check if source is now empty and delete key if so
        let src_count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![src_key_id],
            |row| row.get(0),
        )?;
        if src_count == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![src_key_id])?;
        } else {
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, src_key_id],
            )?;
        }

        // Get or create destination key
        // Release and reacquire lock to avoid deadlock
        let dest_key_id = if source == destination && src_count > 0 {
            drop(conn); // Must drop before reacquiring below
            src_key_id
        } else {
            // Need to release conn for get_or_create_list_key
            drop(conn);
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            self.get_or_create_list_key(&conn, destination)?
        };

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Push to destination
        match whereto {
            ListDirection::Left => {
                let min_pos: i64 = conn
                    .query_row(
                        "SELECT MIN(pos) FROM lists WHERE key_id = ?1",
                        params![dest_key_id],
                        |row| row.get::<_, Option<i64>>(0),
                    )
                    .unwrap_or(None)
                    .unwrap_or(Self::LIST_GAP);
                let pos = min_pos - Self::LIST_GAP;
                conn.execute(
                    "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                    params![dest_key_id, pos, element],
                )?;
            }
            ListDirection::Right => {
                let max_pos: i64 = conn
                    .query_row(
                        "SELECT MAX(pos) FROM lists WHERE key_id = ?1",
                        params![dest_key_id],
                        |row| row.get::<_, Option<i64>>(0),
                    )
                    .unwrap_or(None)
                    .unwrap_or(0);
                let pos = max_pos + Self::LIST_GAP;
                conn.execute(
                    "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
                    params![dest_key_id, pos, element],
                )?;
            }
        }

        // Update destination timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        drop(conn);
        let _ = self.record_history(self.selected_db, source, "LMOVE", None);
        let _ = self.record_history(self.selected_db, destination, "LMOVE", None);

        Ok(Some(element))
    }

    /// LPOP key [count] - remove and return elements from head
    pub fn lpop(&self, key: &str, count: Option<usize>) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        let count = count.unwrap_or(1);

        // Get elements from head (lowest positions)
        let mut stmt = conn
            .prepare("SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT ?2")?;
        let rows = stmt.query_map(params![key_id, count as i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let mut results = Vec::new();
        let mut positions = Vec::new();
        for row in rows {
            let (pos, value) = row?;
            positions.push(pos);
            results.push(value);
        }

        // Delete popped elements
        for pos in &positions {
            conn.execute(
                "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
            )?;
        }

        // Clean up empty list
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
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

        Ok(results)
    }

    /// RPOP key [count] - remove and return elements from tail
    pub fn rpop(&self, key: &str, count: Option<usize>) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        let count = count.unwrap_or(1);

        // Get elements from tail (highest positions)
        let mut stmt = conn
            .prepare("SELECT pos, value FROM lists WHERE key_id = ?1 ORDER BY pos DESC LIMIT ?2")?;
        let rows = stmt.query_map(params![key_id, count as i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let mut results = Vec::new();
        let mut positions = Vec::new();
        for row in rows {
            let (pos, value) = row?;
            positions.push(pos);
            results.push(value);
        }

        // Delete popped elements
        for pos in &positions {
            conn.execute(
                "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
            )?;
        }

        // Clean up empty list
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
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

        Ok(results)
    }

    /// LLEN key - get list length
    pub fn llen(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// LRANGE key start stop - get range of elements
    pub fn lrange(&self, key: &str, start: i64, stop: i64) -> Result<Vec<Vec<u8>>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        // Only query COUNT if we have negative indices (optimization)
        let len: i64 = if start < 0 || stop < 0 {
            conn.query_row(
                "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?
        } else {
            // For positive indices, we can skip the COUNT and rely on LIMIT/OFFSET
            -1i64 // sentinel value indicating COUNT was not needed
        };

        // Convert negative indices to positive (only if len was queried)
        let (start, stop, _needs_bounds) = if len >= 0 {
            if len == 0 {
                return Ok(vec![]);
            }

            let start = if start < 0 {
                (len + start).max(0)
            } else {
                start.min(len - 1)
            };

            let stop = if stop < 0 {
                (len + stop).max(0)
            } else {
                stop.min(len - 1)
            };

            (start, stop, true)
        } else {
            // For positive indices, don't apply bounds yet
            (start, stop, false)
        };

        // For positive indices, start > stop means empty range
        if start > stop {
            return Ok(vec![]);
        }

        let count = stop - start + 1;

        // Get elements by logical index (ordered by position)
        let mut stmt = conn.prepare(
            "SELECT value FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT ?2 OFFSET ?3",
        )?;
        let rows = stmt.query_map(params![key_id, count, start], |row| {
            row.get::<_, Vec<u8>>(0)
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// LINDEX key index - get element by index
    pub fn lindex(&self, key: &str, index: i64) -> Result<Option<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };


        // Only query list length if we have negative index (optimization)
        let index = if index < 0 {
            // Need to query length for negative index conversion
            let len: i64 = conn.query_row(
                "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?;

            if len == 0 {
                return Ok(None);
            }

            len + index
        } else {
            // For non-negative indices, use as-is
            index
        };

        if index < 0 {
            return Ok(None);
        }

        // Get element at logical index
        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT 1 OFFSET ?2",
            params![key_id, index],
            |row| row.get(0),
        );

        match result {
            Ok(value) => Ok(Some(value)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// LSET key index element - set element at index
    pub fn lset(&self, key: &str, index: i64, value: &[u8]) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::NoSuchKey),
        };

        // Get list length
        let len: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if len == 0 {
            return Err(KvError::OutOfRange);
        }

        // Convert negative index
        let index = if index < 0 { len + index } else { index };

        if index < 0 || index >= len {
            return Err(KvError::OutOfRange);
        }

        // Get position at logical index
        let pos: i64 = conn.query_row(
            "SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC LIMIT 1 OFFSET ?2",
            params![key_id, index],
            |row| row.get(0),
        )?;

        // Update value
        conn.execute(
            "UPDATE lists SET value = ?1 WHERE key_id = ?2 AND pos = ?3",
            params![value, key_id, pos],
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(())
    }

    /// LTRIM key start stop - trim list to specified range
    pub fn ltrim(&self, key: &str, start: i64, stop: i64) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(()), // Non-existent key is OK for LTRIM
        };

        // Get list length
        let len: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if len == 0 {
            return Ok(());
        }

        // Convert negative indices
        let start = if start < 0 {
            (len + start).max(0)
        } else {
            start
        };

        let stop = if stop < 0 {
            len + stop
        } else {
            stop.min(len - 1)
        };

        // If range is invalid or empty, delete all elements
        if start > stop || start >= len {
            conn.execute("DELETE FROM lists WHERE key_id = ?1", params![key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
            return Ok(());
        }

        // Get positions to keep
        let mut stmt = conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
        let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;

        let positions: Vec<i64> = rows.filter_map(|r| r.ok()).collect();

        // Collect positions to delete (outside the keep range)
        let mut to_delete = Vec::new();
        for (i, &pos) in positions.iter().enumerate() {
            let idx = i as i64;
            if idx < start || idx > stop {
                to_delete.push(pos);
            }
        }

        // Delete positions outside range
        for pos in &to_delete {
            conn.execute(
                "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
            )?;
        }

        // Check if list is now empty
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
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

        Ok(())
    }

    /// LREM key count element - remove elements equal to element, returns count removed
    /// count > 0: remove first count occurrences from head to tail
    /// count < 0: remove first |count| occurrences from tail to head
    /// count = 0: remove all occurrences
    pub fn lrem(&self, key: &str, count: i64, element: &[u8]) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0), // Non-existent key returns 0
        };

        // Get all list entries to find matching positions
        let all_positions: Vec<i64> = {
            let mut stmt = conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
            let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;
            rows.filter_map(|r| r.ok()).collect()
        };

        if all_positions.is_empty() {
            return Ok(0);
        }

        // Find indices of matching values
        let mut matching_indices: Vec<usize> = Vec::new();
        for (idx, pos) in all_positions.iter().enumerate() {
            let value: Vec<u8> = conn.query_row(
                "SELECT value FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
                |row| row.get(0),
            )?;
            if value == element {
                matching_indices.push(idx);
            }
        }

        if matching_indices.is_empty() {
            return Ok(0);
        }

        // Determine which indices to delete based on count
        let indices_to_delete: Vec<usize> = if count == 0 {
            // Delete all matches
            matching_indices
        } else if count > 0 {
            // Delete first count matches from head (take from start)
            matching_indices.into_iter().take(count as usize).collect()
        } else {
            // Delete first |count| matches from tail (take from end)
            let abs_count = (-count) as usize;
            let len = matching_indices.len();
            if abs_count >= len {
                matching_indices
            } else {
                matching_indices.into_iter().skip(len - abs_count).collect()
            }
        };

        let removed_count = indices_to_delete.len() as i64;

        // Sort indices in reverse order for safe deletion
        let mut sorted_indices = indices_to_delete;
        sorted_indices.sort_by(|a, b| b.cmp(a));

        // Delete in reverse order to maintain correct indices
        for idx in sorted_indices {
            let pos = all_positions[idx];
            conn.execute(
                "DELETE FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
            )?;
        }

        // Check if list is now empty
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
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

            // Drop lock before calling record_history to avoid deadlock
            drop(conn);

            // Record history for LREM operation
            let _ = self.record_history(self.selected_db, key, "LREM", None);

            // Notify watchers
            if self.is_server_mode() {
                let key = key.to_string();
                let db = self.clone();
                tokio::spawn(async move {
                    let _ = db.notify_key(&key).await;
                });
            }
        }

        Ok(removed_count)
    }

    /// LINSERT key BEFORE|AFTER pivot element - insert element before or after pivot
    /// Returns: length of list after insert, 0 if key doesn't exist, -1 if pivot not found
    pub fn linsert(&self, key: &str, before: bool, pivot: &[u8], element: &[u8]) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_list_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0), // Key doesn't exist
        };

        // Find the position of the pivot element
        let positions: Vec<i64> = {
            let mut stmt = conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
            let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;
            rows.filter_map(|r| r.ok()).collect()
        };
        let mut pivot_pos: Option<i64> = None;

        for pos in &positions {
            let value: Vec<u8> = conn.query_row(
                "SELECT value FROM lists WHERE key_id = ?1 AND pos = ?2",
                params![key_id, pos],
                |row| row.get(0),
            )?;
            if value == pivot {
                pivot_pos = Some(*pos);
                break;
            }
        }

        let pivot_pos = match pivot_pos {
            Some(p) => p,
            None => return Ok(-1), // Pivot not found
        };

        // Find the next and previous positions to insert between
        let target_pos = if before {
            // Insert before pivot: use position between previous and pivot
            let prev_idx = positions.iter().position(|&p| p == pivot_pos).unwrap_or(0);
            if prev_idx == 0 {
                // Insert at head: use position less than pivot
                pivot_pos - Self::LIST_GAP
            } else {
                // Insert between previous and pivot
                let prev_pos = positions[prev_idx - 1];
                let next_pos = pivot_pos;
                if prev_pos < next_pos - 1 {
                    (prev_pos + next_pos) / 2
                } else {
                    // Need to rebalance
                    self.rebalance_list(&conn, key_id)?;
                    // Re-find pivot and positions after rebalancing
                    let mut stmt =
                        conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
                    let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;
                    let new_positions: Vec<i64> = rows.filter_map(|r| r.ok()).collect();
                    let prev_idx = new_positions
                        .iter()
                        .position(|&p| {
                            let v: std::result::Result<Vec<u8>, _> = conn.query_row(
                                "SELECT value FROM lists WHERE key_id = ?1 AND pos = ?2",
                                params![key_id, p],
                                |row| row.get(0),
                            );
                            v.ok().as_ref() == Some(&pivot.to_vec())
                        })
                        .unwrap_or(0);
                    if prev_idx == 0 {
                        new_positions[0] - Self::LIST_GAP
                    } else {
                        let prev = new_positions[prev_idx - 1];
                        let curr = new_positions[prev_idx];
                        (prev + curr) / 2
                    }
                }
            }
        } else {
            // Insert after pivot: use position between pivot and next
            let pivot_idx = positions.iter().position(|&p| p == pivot_pos).unwrap_or(0);
            if pivot_idx == positions.len() - 1 {
                // Insert at tail: use position greater than pivot
                pivot_pos + Self::LIST_GAP
            } else {
                // Insert between pivot and next
                let curr_pos = pivot_pos;
                let next_pos = positions[pivot_idx + 1];
                if curr_pos < next_pos - 1 {
                    (curr_pos + next_pos) / 2
                } else {
                    // Need to rebalance
                    self.rebalance_list(&conn, key_id)?;
                    // Re-find pivot and positions after rebalancing
                    let mut stmt =
                        conn.prepare("SELECT pos FROM lists WHERE key_id = ?1 ORDER BY pos ASC")?;
                    let rows = stmt.query_map(params![key_id], |row| row.get::<_, i64>(0))?;
                    let new_positions: Vec<i64> = rows.filter_map(|r| r.ok()).collect();
                    let pivot_idx = new_positions
                        .iter()
                        .position(|&p| {
                            let v: std::result::Result<Vec<u8>, _> = conn.query_row(
                                "SELECT value FROM lists WHERE key_id = ?1 AND pos = ?2",
                                params![key_id, p],
                                |row| row.get(0),
                            );
                            v.ok().as_ref() == Some(&pivot.to_vec())
                        })
                        .unwrap_or(0);
                    if pivot_idx == new_positions.len() - 1 {
                        new_positions[pivot_idx] + Self::LIST_GAP
                    } else {
                        let curr = new_positions[pivot_idx];
                        let next = new_positions[pivot_idx + 1];
                        (curr + next) / 2
                    }
                }
            }
        };

        // Insert the element
        conn.execute(
            "INSERT INTO lists (key_id, pos, value) VALUES (?1, ?2, ?3)",
            params![key_id, target_pos, element],
        )?;

        // Get new list length
        let length: i64 = conn.query_row(
            "SELECT COUNT(*) FROM lists WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Drop lock before calling record_history to avoid deadlock
        drop(conn);

        // Record history for LINSERT operation
        let _ = self.record_history(self.selected_db, key, "LINSERT", None);

        // Notify watchers
        if self.is_server_mode() {
            let key = key.to_string();
            let db = self.clone();
            tokio::spawn(async move {
                let _ = db.notify_key(&key).await;
            });
        }

        Ok(length)
    }
}
