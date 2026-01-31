//! String Operations
//!
//! This module implements Redis string commands: INCR, DECR, INCRBY, DECRBY,
//! INCRBYFLOAT, MGET, MSET, APPEND, STRLEN, GETRANGE, SETRANGE.

use rusqlite::{params, Connection};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::KeyType;

impl Db {
    // --- Session 3: String Operations ---

    /// INCR key - increment by 1, creates key with value 0 if not exists
    pub fn incr(&self, key: &str) -> Result<i64> {
        self.incrby(key, 1)
    }

    /// DECR key - decrement by 1
    pub fn decr(&self, key: &str) -> Result<i64> {
        self.incrby(key, -1)
    }

    /// INCRBY key increment - increment by integer amount
    pub fn incrby(&self, key: &str, increment: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // First check if the key exists and get its type
        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        let (current_val, preserve_ttl): (i64, Option<i64>) = match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - treat as new key
                        (0, None)
                    } else {
                        // Check type - must be string
                        if key_type != KeyType::String as i32 {
                            return Err(KvError::WrongType);
                        }
                        // Get the current value
                        let value: Vec<u8> = conn
                            .query_row(
                                "SELECT value FROM strings WHERE key_id = ?1",
                                params![key_id],
                                |row| row.get(0),
                            )
                            .unwrap_or_default();
                        let s = std::str::from_utf8(&value).map_err(|_| KvError::NotInteger)?;
                        let val = s.parse().map_err(|_| KvError::NotInteger)?;
                        (val, Some(exp))
                    }
                } else {
                    // Check type - must be string
                    if key_type != KeyType::String as i32 {
                        return Err(KvError::WrongType);
                    }
                    // Get the current value
                    let value: Vec<u8> = conn
                        .query_row(
                            "SELECT value FROM strings WHERE key_id = ?1",
                            params![key_id],
                            |row| row.get(0),
                        )
                        .unwrap_or_default();
                    let s = std::str::from_utf8(&value).map_err(|_| KvError::NotInteger)?;
                    let val = s.parse().map_err(|_| KvError::NotInteger)?;
                    (val, None)
                }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => (0, None),
            Err(e) => return Err(e.into()),
        };

        let new_val = current_val.checked_add(increment)
            .ok_or_else(|| KvError::Other("increment or decrement would overflow".to_string()))?;
        let new_val_bytes = new_val.to_string().into_bytes();

        // Upsert key and get key_id in one statement (RETURNING eliminates extra SELECT)
        let key_id: i64 = conn.query_row(
            "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)
             ON CONFLICT(db, key) DO UPDATE SET
                 type = excluded.type,
                 expire_at = excluded.expire_at,
                 updated_at = excluded.updated_at,
                 version = version + 1
             RETURNING id",
            params![db, key, KeyType::String as i32, preserve_ttl, now],
            |row| row.get(0),
        )?;

        // Upsert value
        conn.execute(
            "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
             ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
            params![key_id, new_val_bytes],
        )?;

        Ok(new_val)
    }

    /// DECRBY key decrement - decrement by integer amount
    pub fn decrby(&self, key: &str, decrement: i64) -> Result<i64> {
        let neg = decrement.checked_neg()
            .ok_or_else(|| KvError::Other("increment or decrement would overflow".to_string()))?;
        self.incrby(key, neg)
    }

    /// INCRBYFLOAT key increment - increment by float amount
    pub fn incrbyfloat(&self, key: &str, increment: f64) -> Result<String> {
        // Redis rejects NaN and Infinity as increment values
        if increment.is_nan() || increment.is_infinite() {
            return Err(KvError::Other("increment would produce NaN or Infinity".to_string()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // First check if the key exists and get its type
        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        let (current_val, preserve_ttl): (f64, Option<i64>) = match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete the old key first, then treat as non-existent
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        (0.0, None)
                    } else {
                        // Check type - must be string
                        if key_type != KeyType::String as i32 {
                            return Err(KvError::WrongType);
                        }
                        // Get the current value
                        let value: Vec<u8> = conn
                            .query_row(
                                "SELECT value FROM strings WHERE key_id = ?1",
                                params![key_id],
                                |row| row.get(0),
                            )
                            .unwrap_or_default();
                        let s = std::str::from_utf8(&value).map_err(|_| KvError::NotFloat)?;
                        let val = s.parse().map_err(|_| KvError::NotFloat)?;
                        (val, Some(exp))
                    }
                } else {
                    // Check type - must be string
                    if key_type != KeyType::String as i32 {
                        return Err(KvError::WrongType);
                    }
                    // Get the current value
                    let value: Vec<u8> = conn
                        .query_row(
                            "SELECT value FROM strings WHERE key_id = ?1",
                            params![key_id],
                            |row| row.get(0),
                        )
                        .unwrap_or_default();
                    let s = std::str::from_utf8(&value).map_err(|_| KvError::NotFloat)?;
                    let val = s.parse().map_err(|_| KvError::NotFloat)?;
                    (val, None)
                }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => (0.0, None),
            Err(e) => return Err(e.into()),
        };

        let new_val = current_val + increment;

        // Redis rejects results that produce NaN or Infinity
        if new_val.is_nan() || new_val.is_infinite() {
            return Err(KvError::Other("increment would produce NaN or Infinity".to_string()));
        }

        // Format like Redis: remove trailing zeros, ensure decimal point for integers
        let formatted = if new_val.fract() == 0.0 {
            format!("{:.0}", new_val)
        } else {
            // Trim trailing zeros but keep at least one decimal place
            let s = format!("{}", new_val);
            s.trim_end_matches('0').trim_end_matches('.').to_string()
        };

        let new_val_bytes = formatted.as_bytes();

        // Upsert key and get key_id in one statement
        let key_id: i64 = conn.query_row(
            "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)
             ON CONFLICT(db, key) DO UPDATE SET
                 type = excluded.type,
                 expire_at = excluded.expire_at,
                 updated_at = excluded.updated_at,
                 version = version + 1
             RETURNING id",
            params![db, key, KeyType::String as i32, preserve_ttl, now],
            |row| row.get(0),
        )?;

        // Upsert value
        conn.execute(
            "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
             ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
            params![key_id, new_val_bytes],
        )?;

        Ok(formatted)
    }

    /// MGET key [key ...] - get multiple keys (batch optimized)
    pub fn mget(&self, keys: &[&str]) -> Vec<Option<Vec<u8>>> {
        if keys.is_empty() {
            return Vec::new();
        }

        self.maybe_autovacuum();
        let db = self.selected_db;
        let now = Self::now_ms();

        // Build placeholders for IN clause: (?2, ?3, ?4, ...)
        let placeholders: Vec<String> = (0..keys.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        // Single batch query joining keys and strings
        let sql = format!(
            "SELECT k.key, s.value, k.id, k.type, k.expire_at
             FROM keys k
             LEFT JOIN strings s ON k.id = s.key_id
             WHERE k.db = ?1 AND k.key IN ({})
             AND k.type = {}",
            in_clause,
            KeyType::String as i32
        );

        // Build params: [db, key1, key2, ...]
        let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(keys.len() + 1);
        params_vec.push(Box::new(db));
        for key in keys {
            params_vec.push(Box::new(key.to_string()));
        }
        let params_refs: Vec<&dyn rusqlite::ToSql> =
            params_vec.iter().map(|b| b.as_ref()).collect();

        // Execute query and collect results into a map
        // Use read pool if available, otherwise write connection

        // Helper closure to execute query and collect results
        let execute_query =
            |conn: &Connection| -> std::collections::HashMap<String, (Option<Vec<u8>>, i64, Option<i64>)> {
                let mut map = std::collections::HashMap::new();
                if let Ok(mut stmt) = conn.prepare(&sql) {
                    if let Ok(rows) = stmt.query_map(params_refs.as_slice(), |row| {
                        let key: String = row.get(0)?;
                        let value: Option<Vec<u8>> = row.get(1)?;
                        let key_id: i64 = row.get(2)?;
                        let expire_at: Option<i64> = row.get(4)?;
                        Ok((key, value, key_id, expire_at))
                    }) {
                        for row_result in rows {
                            if let Ok((key, value, key_id, expire_at)) = row_result {
                                map.insert(key, (value, key_id, expire_at));
                            }
                        }
                    }
                }
                map
            };

        let results_map = if let Some(pool_idx) = self.get_read_conn_index() {
            // Use read connection from pool
            let conn = self.core.read_pool[pool_idx]
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            execute_query(&conn)
        } else {
            // Fallback to write connection for :memory: databases
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            execute_query(&conn)
        };

        // Handle expiration, build result in original key order
        let mut expired_keys: Vec<String> = Vec::new();

        let results: Vec<Option<Vec<u8>>> = keys
            .iter()
            .map(|key| {
                if let Some((value, _key_id, expire_at)) = results_map.get(*key) {
                    // Check expiration
                    if let Some(exp) = expire_at {
                        if *exp <= now {
                            expired_keys.push(key.to_string());
                            return None;
                        }
                    }
                    value.clone()
                } else {
                    None
                }
            })
            .collect();

        // Lazy delete expired keys (uses write connection)
        if !expired_keys.is_empty() {
            let expired_refs: Vec<&str> = expired_keys.iter().map(|s| s.as_str()).collect();
            let _ = self.del(&expired_refs);
        }

        results
    }

    /// MSET key value [key value ...] - set multiple key-value pairs atomically
    pub fn mset(&self, pairs: &[(&str, &[u8])]) -> Result<()> {
        if pairs.is_empty() {
            return Ok(());
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Use a transaction for atomicity
        conn.execute("BEGIN IMMEDIATE", [])?;

        let result = (|| -> Result<()> {
            for (key, value) in pairs {
                // Upsert key and get key_id in one query using RETURNING
                // This eliminates the N+1 pattern (was 3 queries per key, now 2)
                let key_id: i64 = conn.query_row(
                    "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
                     VALUES (?1, ?2, ?3, NULL, ?4, 1)
                     ON CONFLICT(db, key) DO UPDATE SET
                         type = excluded.type,
                         expire_at = excluded.expire_at,
                         updated_at = excluded.updated_at,
                         version = version + 1
                     RETURNING id",
                    params![db, key, KeyType::String as i32, now],
                    |row| row.get(0),
                )?;

                // Upsert value
                conn.execute(
                    "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
                     ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
                    params![key_id, *value],
                )?;
            }
            Ok(())
        })();

        match result {
            Ok(()) => {
                conn.execute("COMMIT", [])?;
                Ok(())
            }
            Err(e) => {
                let _ = conn.execute("ROLLBACK", []);
                Err(e)
            }
        }
    }

    /// MSETNX key value [key value ...] - set multiple keys only if NONE exist (atomic)
    pub fn msetnx(&self, pairs: &[(&str, &[u8])]) -> Result<bool> {
        if pairs.is_empty() {
            return Ok(true);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute("BEGIN IMMEDIATE", [])?;

        let result = (|| -> Result<bool> {
            // Check all keys atomically within the transaction
            for (key, _) in pairs {
                let exists: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM keys WHERE db = ?1 AND key = ?2 AND (expire_at IS NULL OR expire_at > ?3))",
                    params![db, key, now],
                    |row| row.get(0),
                )?;
                if exists {
                    return Ok(false);
                }
            }

            // Set all keys
            for (key, value) in pairs {
                let key_id: i64 = conn.query_row(
                    "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
                     VALUES (?1, ?2, ?3, NULL, ?4, 1)
                     ON CONFLICT(db, key) DO UPDATE SET
                         type = excluded.type,
                         expire_at = excluded.expire_at,
                         updated_at = excluded.updated_at,
                         version = version + 1
                     RETURNING id",
                    params![db, key, KeyType::String as i32, now],
                    |row| row.get(0),
                )?;

                conn.execute(
                    "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
                     ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
                    params![key_id, *value],
                )?;
            }
            Ok(true)
        })();

        match result {
            Ok(true) => {
                conn.execute("COMMIT", [])?;
                Ok(true)
            }
            Ok(false) => {
                let _ = conn.execute("ROLLBACK", []);
                Ok(false)
            }
            Err(e) => {
                let _ = conn.execute("ROLLBACK", []);
                Err(e)
            }
        }
    }

    /// APPEND key value - append to string, create if not exists
    pub fn append(&self, key: &str, value: &[u8]) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
        // First check if the key exists and get its type
        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete key (CASCADE cleans up) and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        let new_key_id: i64 = conn.query_row(
                            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1) RETURNING id",
                            params![db, key, KeyType::String as i32, now],
                            |row| row.get(0),
                        )?;
                        conn.execute(
                            "INSERT INTO strings (key_id, value) VALUES (?1, ?2)",
                            params![new_key_id, value],
                        )?;
                        return Ok(value.len() as i64);
                    }
                }

                // Check type - must be string
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }

                // Get the current string value
                let current_value: Vec<u8> = conn
                    .query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_default();

                let mut new_value = current_value;
                new_value.extend_from_slice(value);
                let new_len = new_value.len() as i64;

                // Update value (preserve existing TTL - Redis behavior)
                conn.execute(
                    "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
                     ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
                    params![key_id, new_value],
                )?;

                // Update timestamp but preserve expiration
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;

                Ok(new_len)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                // Create new key using RETURNING to avoid extra SELECT
                let key_id: i64 = conn.query_row(
                    "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1) RETURNING id",
                    params![db, key, KeyType::String as i32, now],
                    |row| row.get(0),
                )?;
                conn.execute(
                    "INSERT INTO strings (key_id, value) VALUES (?1, ?2)",
                    params![key_id, value],
                )?;
                Ok(value.len() as i64)
            }
            Err(e) => Err(e.into()),
        }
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

    /// STRLEN key - get string length (0 if not exists)
    pub fn strlen(&self, key: &str) -> Result<i64> {
        match self.get(key)? {
            Some(value) => Ok(value.len() as i64),
            None => Ok(0),
        }
    }

    /// GETRANGE key start end - get substring (supports negative indices)
    pub fn getrange(&self, key: &str, start: i64, end: i64) -> Result<Vec<u8>> {
        let value = match self.get(key)? {
            Some(v) => v,
            None => return Ok(Vec::new()),
        };

        let len = value.len() as i64;
        if len == 0 {
            return Ok(Vec::new());
        }

        // Convert negative indices
        let start = if start < 0 {
            (len + start).max(0)
        } else {
            start.min(len)
        };

        let end = if end < 0 {
            (len + end).max(0)
        } else {
            end.min(len - 1)
        };

        // Check valid range
        if start > end || start >= len {
            return Ok(Vec::new());
        }

        Ok(value[start as usize..=end as usize].to_vec())
    }

    /// SETRANGE key offset value - overwrite part of string at offset (atomic, single lock)
    pub fn setrange(&self, key: &str, offset: i64, value: &[u8]) -> Result<i64> {
        if offset < 0 {
            return Err(KvError::OutOfRange);
        }

        let offset = offset as usize;
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Get current value, type, and TTL in single query
        let existing = match conn.query_row(
            "SELECT k.id, k.type, k.expire_at, s.value
             FROM keys k LEFT JOIN strings s ON k.id = s.key_id
             WHERE k.db = ?1 AND k.key = ?2",
            params![db, key],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<Vec<u8>>>(3)?,
                ))
            },
        ) {
            Ok(info) => Some(info),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(e) => return Err(e.into()),
        };

        let (current, expire_at) = match &existing {
            Some((_, key_type, expire_at, value_opt)) => {
                if expire_at.map_or(false, |e| e <= now) {
                    (Vec::new(), None) // expired, treat as new key
                } else if *key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                } else {
                    (value_opt.clone().unwrap_or_default(), *expire_at)
                }
            }
            None => (Vec::new(), None),
        };

        // Pad with zeros if needed
        let mut new_value = if current.len() < offset {
            let mut v = current;
            v.resize(offset, 0);
            v
        } else {
            current
        };

        // Extend if value goes beyond current length
        let end = offset + value.len();
        if new_value.len() < end {
            new_value.resize(end, 0);
        }

        // Copy value at offset
        new_value[offset..end].copy_from_slice(value);
        let new_len = new_value.len() as i64;

        // Upsert key preserving TTL, get key_id via RETURNING
        let key_id: i64 = conn.query_row(
            "INSERT INTO keys (db, key, type, expire_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)
             ON CONFLICT(db, key) DO UPDATE SET
                 type = excluded.type,
                 expire_at = excluded.expire_at,
                 updated_at = excluded.updated_at,
                 version = version + 1
             RETURNING id",
            params![db, key, KeyType::String as i32, expire_at, now],
            |row| row.get(0),
        )?;

        // Upsert value
        conn.execute(
            "INSERT INTO strings (key_id, value) VALUES (?1, ?2)
             ON CONFLICT(key_id) DO UPDATE SET value = excluded.value",
            params![key_id, &new_value],
        )?;

        Ok(new_len)
    }
}
