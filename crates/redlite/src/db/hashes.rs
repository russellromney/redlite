//! Hash Operations
//!
//! This module implements Redis hash commands: HSET, HGET, HMGET, HGETALL,
//! HDEL, HEXISTS, HKEYS, HVALS, HLEN, HINCRBY, HINCRBYFLOAT, HSETNX, HSCAN,
//! and Redis 7.4+ per-field TTL commands: HEXPIRE, HPEXPIRE, HEXPIREAT,
//! HPEXPIREAT, HTTL, HPTTL, HEXPIRETIME, HPEXPIRETIME, HPERSIST,
//! HGETDEL, HGETEX, HSETEX.

use rusqlite::{params, Connection, OptionalExtension};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::KeyType;

impl Db {
    // --- Session 6: Hash Operations ---

    /// Helper to get or create a hash key, returns key_id
    fn get_or_create_hash_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if key exists and is correct type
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
                        return self.create_hash_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::Hash as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_hash_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    fn create_hash_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::Hash as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    /// Helper to get hash key_id if it exists and is not expired
    fn get_hash_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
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
                if key_type != KeyType::Hash as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// HSET key field value [field value ...] - set hash field(s), returns number of new fields
    pub fn hset(&self, key: &str, pairs: &[(&str, &[u8])]) -> Result<i64> {
        if pairs.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_hash_key(&conn, key)?;
        let now = Self::now_ms();

        // Deduplicate fields - last occurrence wins (Redis behavior)
        let mut unique_fields: std::collections::HashMap<&str, &[u8]> = std::collections::HashMap::new();
        let mut order: Vec<&str> = Vec::new();
        for (field, value) in pairs {
            if !unique_fields.contains_key(field) {
                order.push(field);
            }
            unique_fields.insert(field, value);
        }
        let deduped: Vec<(&str, &[u8])> = order.iter().map(|f| (*f, unique_fields[f])).collect();

        // Count existing non-expired fields (using deduplicated list)
        let placeholders: Vec<String> = (0..deduped.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");
        let now_idx = deduped.len() + 2;

        let count_sql = format!(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND field IN ({}) AND (expire_at IS NULL OR expire_at > ?{})",
            in_clause, now_idx
        );

        let mut count_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(deduped.len() + 2);
        count_params.push(Box::new(key_id));
        for (field, _) in &deduped {
            count_params.push(Box::new(field.to_string()));
        }
        count_params.push(Box::new(now));
        let count_refs: Vec<&dyn rusqlite::ToSql> =
            count_params.iter().map(|b| b.as_ref()).collect();

        let existing_count: i64 = conn
            .query_row(&count_sql, count_refs.as_slice(), |row| row.get(0))
            .unwrap_or(0);

        // Batch insert/update all fields using prepared statement
        // Clear expire_at on upsert (writing a new value clears any field TTL)
        {
            let mut stmt = conn.prepare_cached(
                "INSERT INTO hashes (key_id, field, value, expire_at) VALUES (?1, ?2, ?3, NULL)
                 ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value, expire_at = NULL",
            )?;

            for (field, value) in &deduped {
                stmt.execute(params![key_id, field, value])?;
            }
        } // stmt dropped here

        let new_fields = deduped.len() as i64 - existing_count;

        // Update key timestamp and version
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        // Release connection before auto-indexing and history recording
        drop(conn);

        // Auto-index into FTS5 tables for any matching indexes
        let _ = self.ft_index_document(key, key_id);

        // Record history for HSET operation
        let _ = self.record_history(self.selected_db, key, "HSET", None);

        Ok(new_fields)
    }

    /// HGET key field - get hash field value
    pub fn hget(&self, key: &str, field: &str) -> Result<Option<Vec<u8>>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2 AND (expire_at IS NULL OR expire_at > ?3)",
            params![key_id, field, now],
            |row| row.get(0),
        );

        match result {
            Ok(value) => Ok(Some(value)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// HMGET key field [field ...] - get multiple hash field values (batch optimized)
    pub fn hmget(&self, key: &str, fields: &[&str]) -> Result<Vec<Option<Vec<u8>>>> {
        if fields.is_empty() {
            return Ok(Vec::new());
        }

        let now = Self::now_ms();

        // Batch optimization: single query with IN clause instead of per-field queries
        let placeholders: Vec<String> = (0..fields.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");
        let now_idx = fields.len() + 2;

        let sql = format!(
            "SELECT field, value FROM hashes WHERE key_id = ?1 AND field IN ({}) AND (expire_at IS NULL OR expire_at > ?{})",
            in_clause, now_idx
        );

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![None; fields.len()]),
        };

        // Build params: [key_id, field1, field2, ..., now]
        let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(fields.len() + 2);
        params_vec.push(Box::new(key_id));
        for field in fields {
            params_vec.push(Box::new(field.to_string()));
        }
        params_vec.push(Box::new(now));
        let params_refs: Vec<&dyn rusqlite::ToSql> =
            params_vec.iter().map(|b| b.as_ref()).collect();

        // Execute query and collect results into a map
        let mut results_map: std::collections::HashMap<String, Vec<u8>> =
            std::collections::HashMap::new();

        if let Ok(mut stmt) = conn.prepare(&sql) {
            if let Ok(rows) = stmt.query_map(params_refs.as_slice(), |row| {
                let field: String = row.get(0)?;
                let value: Vec<u8> = row.get(1)?;
                Ok((field, value))
            }) {
                for row_result in rows {
                    if let Ok((field, value)) = row_result {
                        results_map.insert(field, value);
                    }
                }
            }
        }

        // Build result in original field order
        let results: Vec<Option<Vec<u8>>> = fields
            .iter()
            .map(|field| results_map.remove(*field))
            .collect();

        Ok(results)
    }

    /// HGETALL key - get all field-value pairs
    pub fn hgetall(&self, key: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };

        let mut stmt = conn.prepare(
            "SELECT field, value FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2)"
        )?;
        let rows = stmt.query_map(params![key_id, now], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// HDEL key field [field ...] - delete hash fields, returns count deleted
    pub fn hdel(&self, key: &str, fields: &[&str]) -> Result<i64> {
        if fields.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let placeholders: String = (0..fields.len())
            .map(|i| format!("?{}", i + 2))
            .collect::<Vec<_>>()
            .join(",");

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let txn_result = (|| -> Result<(i64, bool)> {

        // Count only non-expired fields that will actually be deleted (Redis semantics)
        let now_idx = fields.len() + 2;
        let count_sql = format!(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND field IN ({}) AND (expire_at IS NULL OR expire_at > ?{})",
            placeholders, now_idx
        );

        let mut count_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(fields.len() + 2);
        count_params.push(Box::new(key_id));
        for field in fields {
            count_params.push(Box::new(field.to_string()));
        }
        count_params.push(Box::new(now));
        let count_refs: Vec<&dyn rusqlite::ToSql> = count_params.iter().map(|b| b.as_ref()).collect();
        let count: i64 = conn.query_row(&count_sql, count_refs.as_slice(), |row| row.get(0))?;

        // Delete all matching fields (including expired ones for cleanup)
        let del_sql = format!(
            "DELETE FROM hashes WHERE key_id = ?1 AND field IN ({})",
            placeholders
        );

        {
            let mut stmt = conn.prepare(&del_sql)?;

            let mut params_vec: Vec<&dyn rusqlite::ToSql> = vec![&key_id];
            for field in fields {
                params_vec.push(field);
            }

            stmt.execute(params_vec.as_slice())?;
        }

        // Check if hash has any remaining non-expired fields and delete key if empty
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2)",
            params![key_id, now],
            |row| row.get(0),
        )?;

        let key_deleted = if remaining == 0 {
            conn.execute("DELETE FROM hashes WHERE key_id = ?1", params![key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
            true
        } else {
            if count > 0 {
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;
            }
            false
        };

        Ok((count, key_deleted))
        })();

        match txn_result {
            Ok((count, key_deleted)) => {
                conn.execute_batch("COMMIT")?;
                drop(conn);
                // Update FTS index to reflect deleted fields
                if count > 0 {
                    if key_deleted {
                        let _ = self.ft_unindex_document(key, key_id);
                    } else {
                        let _ = self.ft_index_document(key, key_id);
                    }
                }
                Ok(count as i64)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// HEXISTS key field - check if field exists in hash
    pub fn hexists(&self, key: &str, field: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM hashes WHERE key_id = ?1 AND field = ?2 AND (expire_at IS NULL OR expire_at > ?3)",
                params![key_id, field, now],
                |_| Ok(true),
            )
            .unwrap_or(false);

        Ok(exists)
    }

    /// HSTRLEN key field - returns the string length of the value for field in the hash stored at key.
    /// Returns 0 if key does not exist or field does not exist.
    pub fn hstrlen(&self, key: &str, field: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let result: std::result::Result<i64, _> = conn.query_row(
            "SELECT LENGTH(value) FROM hashes WHERE key_id = ?1 AND field = ?2 AND (expire_at IS NULL OR expire_at > ?3)",
            params![key_id, field, now],
            |row| row.get(0),
        );

        match result {
            Ok(len) => Ok(len),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// HKEYS key - get all field names
    pub fn hkeys(&self, key: &str) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };

        let mut stmt = conn.prepare(
            "SELECT field FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2)"
        )?;
        let rows = stmt.query_map(params![key_id, now], |row| row.get(0))?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// HVALS key - get all values
    pub fn hvals(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };

        let mut stmt = conn.prepare(
            "SELECT value FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2)"
        )?;
        let rows = stmt.query_map(params![key_id, now], |row| row.get(0))?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// HLEN key - get number of fields in hash
    pub fn hlen(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2)",
            params![key_id, now],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// HINCRBY key field increment - increment hash field by integer
    pub fn hincrby(&self, key: &str, field: &str, increment: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Get current value (only if field is not expired)
        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2 AND (expire_at IS NULL OR expire_at > ?3)",
            params![key_id, field, now],
            |row| row.get(0),
        );

        let current_val: i64 = match result {
            Ok(value) => {
                let s = std::str::from_utf8(&value).map_err(|_| KvError::NotInteger)?;
                s.parse().map_err(|_| KvError::NotInteger)?
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => 0,
            Err(e) => return Err(e.into()),
        };

        let new_val = current_val.checked_add(increment)
            .ok_or_else(|| KvError::Other("increment or decrement would overflow".to_string()))?;
        let new_val_bytes = new_val.to_string().into_bytes();

        // Upsert field, clearing expire_at
        conn.execute(
            "INSERT INTO hashes (key_id, field, value, expire_at) VALUES (?1, ?2, ?3, NULL)
             ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value, expire_at = NULL",
            params![key_id, field, new_val_bytes],
        )?;

        // Update key timestamp
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(new_val)
    }

    /// HINCRBYFLOAT key field increment - increment hash field by float
    pub fn hincrbyfloat(&self, key: &str, field: &str, increment: f64) -> Result<String> {
        // Redis rejects NaN and Infinity as increment values
        if increment.is_nan() || increment.is_infinite() {
            return Err(KvError::Other("increment would produce NaN or Infinity".to_string()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Get current value (only if field is not expired)
        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2 AND (expire_at IS NULL OR expire_at > ?3)",
            params![key_id, field, now],
            |row| row.get(0),
        );

        let current_val: f64 = match result {
            Ok(value) => {
                let s = std::str::from_utf8(&value).map_err(|_| KvError::NotFloat)?;
                s.parse().map_err(|_| KvError::NotFloat)?
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => 0.0,
            Err(e) => return Err(e.into()),
        };

        let new_val = current_val + increment;

        // Redis rejects results that produce NaN or Infinity
        if new_val.is_nan() || new_val.is_infinite() {
            return Err(KvError::Other("increment would produce NaN or Infinity".to_string()));
        }

        // Format like Redis
        let formatted = if new_val.fract() == 0.0 {
            format!("{:.0}", new_val)
        } else {
            let s = format!("{}", new_val);
            s.trim_end_matches('0').trim_end_matches('.').to_string()
        };

        let new_val_bytes = formatted.as_bytes();

        // Upsert field, clearing expire_at
        conn.execute(
            "INSERT INTO hashes (key_id, field, value, expire_at) VALUES (?1, ?2, ?3, NULL)
             ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value, expire_at = NULL",
            params![key_id, field, new_val_bytes],
        )?;

        // Update key timestamp
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(formatted)
    }

    /// HSETNX key field value - set field only if it doesn't exist
    pub fn hsetnx(&self, key: &str, field: &str, value: &[u8]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Check if field exists and is not expired
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM hashes WHERE key_id = ?1 AND field = ?2 AND (expire_at IS NULL OR expire_at > ?3)",
                params![key_id, field, now],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if exists {
            return Ok(false);
        }

        // Insert or overwrite expired field, clearing expire_at
        conn.execute(
            "INSERT INTO hashes (key_id, field, value, expire_at) VALUES (?1, ?2, ?3, NULL)
             ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value, expire_at = NULL",
            params![key_id, field, value],
        )?;

        // Update key timestamp
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(true)
    }

    /// HRANDFIELD key [count [WITHVALUES]]
    /// Return random field(s) from a hash
    pub fn hrandfield(
        &self,
        key: &str,
        count: Option<i64>,
        with_values: bool,
    ) -> Result<Vec<(String, Option<Vec<u8>>)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let count = count.unwrap_or(1);
        let allow_repeats = count < 0;
        let limit = count.abs();

        if allow_repeats {
            // Load all fields once, then sample with replacement
            let mut stmt = conn.prepare(
                "SELECT field, value FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2)",
            )?;
            let all_fields: Vec<(String, Vec<u8>)> = stmt
                .query_map(params![key_id, now], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                })?
                .filter_map(|r| r.ok())
                .collect();
            drop(stmt);

            if all_fields.is_empty() {
                return Ok(vec![]);
            }

            let len = all_fields.len() as i64;
            let mut results = Vec::with_capacity(limit as usize);
            for _ in 0..limit {
                let idx: i64 = conn.query_row(
                    "SELECT ABS(RANDOM()) % ?1",
                    params![len],
                    |row| row.get(0),
                )?;
                let (ref field, ref value) = all_fields[idx as usize];
                results.push((
                    field.clone(),
                    if with_values { Some(value.clone()) } else { None },
                ));
            }
            Ok(results)
        } else {
            let mut stmt = conn.prepare(
                "SELECT field, value FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2) ORDER BY RANDOM() LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![key_id, now, limit], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?;

            let mut results = Vec::new();
            for row in rows {
                let (field, value) = row?;
                results.push((
                    field,
                    if with_values { Some(value) } else { None },
                ));
            }
            Ok(results)
        }
    }

    /// HSCAN key cursor [MATCH pattern] [COUNT count] - cursor-based iteration over hash fields
    /// Cursor is an integer string (rowid of last-seen field), or "0" to start from beginning.
    pub fn hscan(
        &self,
        key: &str,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
    ) -> Result<(String, Vec<(String, Vec<u8>)>)> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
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
                "SELECT rowid, field, value FROM hashes
                 WHERE key_id = ?1 AND rowid > ?2 AND field GLOB ?3
                 AND (expire_at IS NULL OR expire_at > ?5)
                 ORDER BY rowid
                 LIMIT ?4"
            }
            None => {
                "SELECT rowid, field, value FROM hashes
                 WHERE key_id = ?1 AND rowid > ?2
                 AND (expire_at IS NULL OR expire_at > ?4)
                 ORDER BY rowid
                 LIMIT ?3"
            }
        };

        let mut stmt = conn.prepare(sql)?;

        let rows: Vec<(i64, String, Vec<u8>)> = match pattern {
            Some(p) => {
                let iter = stmt.query_map(
                    params![key_id, last_id, p, count as i64, now],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
            None => {
                let iter = stmt.query_map(
                    params![key_id, last_id, count as i64, now],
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

        let fields: Vec<(String, Vec<u8>)> = rows.into_iter().map(|(_, f, v)| (f, v)).collect();
        Ok((next_cursor, fields))
    }

    // --- Redis 7.4+ Hash Field TTL Operations ---

    /// HEXPIRE/HPEXPIRE/HEXPIREAT/HPEXPIREAT - Set expiration on hash fields
    /// expire_at_ms: absolute expiration time in milliseconds since epoch
    /// condition: None, "NX" (only if no TTL), "XX" (only if has TTL), "GT" (only if new > current), "LT" (only if new < current)
    /// Returns per-field: -2 (no such field), 0 (condition not met), 1 (set successfully), 2 (deleted because expire_at_ms is in the past)
    pub fn hexpire_fields(&self, key: &str, fields: &[&str], expire_at_ms: i64, condition: Option<&str>) -> Result<Vec<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![-2; fields.len()]),
        };

        let mut results = Vec::with_capacity(fields.len());

        for field in fields {
            // Check if field exists and is not expired
            let field_info: Option<Option<i64>> = conn.query_row(
                "SELECT expire_at FROM hashes WHERE key_id = ?1 AND field = ?2 AND (expire_at IS NULL OR expire_at > ?3)",
                params![key_id, field, now],
                |row| row.get(0),
            ).optional()?;

            match field_info {
                None => {
                    // Field doesn't exist or is expired
                    results.push(-2);
                }
                Some(current_expire) => {
                    // Check condition
                    let should_set = match condition {
                        None => true,
                        Some("NX") => current_expire.is_none(),
                        Some("XX") => current_expire.is_some(),
                        Some("GT") => match current_expire {
                            Some(curr) => expire_at_ms > curr,
                            None => false, // persistent (no TTL) is "greater" than any finite TTL
                        },
                        Some("LT") => match current_expire {
                            Some(curr) => expire_at_ms < curr,
                            None => true, // any finite TTL is "less" than persistent (no TTL)
                        },
                        _ => true,
                    };

                    if !should_set {
                        results.push(0);
                    } else if expire_at_ms <= now {
                        // Expiration is in the past - delete the field
                        conn.execute(
                            "DELETE FROM hashes WHERE key_id = ?1 AND field = ?2",
                            params![key_id, field],
                        )?;
                        results.push(2);
                    } else {
                        // Set the expiration
                        conn.execute(
                            "UPDATE hashes SET expire_at = ?1 WHERE key_id = ?2 AND field = ?3",
                            params![expire_at_ms, key_id, field],
                        )?;
                        results.push(1);
                    }
                }
            }
        }

        // Clean up hash key if all fields are now gone
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2)",
            params![key_id, now],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM hashes WHERE key_id = ?1", params![key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        }

        Ok(results)
    }

    /// Batch-fetch field expire_at values. Returns per-field:
    /// None = field doesn't exist/expired, Some(None) = no TTL, Some(Some(ms)) = has TTL.
    fn get_field_expire_ats_batch(
        &self,
        conn: &Connection,
        key_id: i64,
        fields: &[&str],
        now: i64,
    ) -> Result<Vec<Option<Option<i64>>>> {
        let placeholders: Vec<String> = (0..fields.len()).map(|i| format!("?{}", i + 2)).collect();
        let now_idx = fields.len() + 2;
        let sql = format!(
            "SELECT field, expire_at FROM hashes WHERE key_id = ?1 AND field IN ({}) AND (expire_at IS NULL OR expire_at > ?{})",
            placeholders.join(", "), now_idx
        );

        let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(fields.len() + 2);
        params_vec.push(Box::new(key_id));
        for field in fields {
            params_vec.push(Box::new(field.to_string()));
        }
        params_vec.push(Box::new(now));
        let refs: Vec<&dyn rusqlite::ToSql> = params_vec.iter().map(|b| b.as_ref()).collect();

        let mut stmt = conn.prepare(&sql)?;
        let rows: Vec<(String, Option<i64>)> = stmt
            .query_map(refs.as_slice(), |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        let mut field_map: std::collections::HashMap<&str, Option<i64>> =
            std::collections::HashMap::with_capacity(rows.len());
        for (field, expire_at) in &rows {
            // Match field back to the original &str from fields slice
            for f in fields {
                if *f == field.as_str() {
                    field_map.insert(f, *expire_at);
                    break;
                }
            }
        }

        Ok(fields.iter().map(|f| field_map.get(f).copied()).collect())
    }

    /// Generic TTL query: batch-fetches expire_at, transforms with the given function.
    fn field_ttl_query<F>(&self, key: &str, fields: &[&str], transform: F) -> Result<Vec<i64>>
    where
        F: Fn(i64, Option<Option<i64>>) -> i64,
    {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![-2; fields.len()]),
        };

        let expires = self.get_field_expire_ats_batch(&conn, key_id, fields, now)?;
        Ok(expires.into_iter().map(|ea| transform(now, ea)).collect())
    }

    /// HTTL - Get TTL of hash fields in seconds.
    pub fn httl_fields(&self, key: &str, fields: &[&str]) -> Result<Vec<i64>> {
        self.field_ttl_query(key, fields, |now, ea| match ea {
            None => -2,
            Some(None) => -1,
            Some(Some(expire_at)) => (expire_at - now) / 1000,
        })
    }

    /// HPTTL - Get TTL of hash fields in milliseconds.
    pub fn hpttl_fields(&self, key: &str, fields: &[&str]) -> Result<Vec<i64>> {
        self.field_ttl_query(key, fields, |now, ea| match ea {
            None => -2,
            Some(None) => -1,
            Some(Some(expire_at)) => expire_at - now,
        })
    }

    /// HEXPIRETIME - Get absolute expiration time of hash fields in seconds since epoch.
    pub fn hexpiretime_fields(&self, key: &str, fields: &[&str]) -> Result<Vec<i64>> {
        self.field_ttl_query(key, fields, |_now, ea| match ea {
            None => -2,
            Some(None) => -1,
            Some(Some(expire_at)) => expire_at / 1000,
        })
    }

    /// HPEXPIRETIME - Get absolute expiration time of hash fields in milliseconds since epoch.
    pub fn hpexpiretime_fields(&self, key: &str, fields: &[&str]) -> Result<Vec<i64>> {
        self.field_ttl_query(key, fields, |_now, ea| match ea {
            None => -2,
            Some(None) => -1,
            Some(Some(expire_at)) => expire_at,
        })
    }

    /// HPERSIST - Remove TTL from hash fields.
    /// Returns per-field: -2 (no such field), -1 (no TTL to remove), 1 (removed)
    pub fn hpersist_fields(&self, key: &str, fields: &[&str]) -> Result<Vec<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![-2; fields.len()]),
        };

        // Batch query all field expire_at values
        let expires = self.get_field_expire_ats_batch(&conn, key_id, fields, now)?;

        let mut results = Vec::with_capacity(fields.len());
        let mut fields_to_persist: Vec<&str> = Vec::new();

        for (i, expire_info) in expires.iter().enumerate() {
            match expire_info {
                None => results.push(-2),
                Some(None) => results.push(-1),
                Some(Some(_)) => {
                    fields_to_persist.push(fields[i]);
                    results.push(1);
                }
            }
        }

        // Batch UPDATE to clear TTL
        if !fields_to_persist.is_empty() {
            let placeholders: Vec<String> = (0..fields_to_persist.len()).map(|i| format!("?{}", i + 2)).collect();
            let sql = format!(
                "UPDATE hashes SET expire_at = NULL WHERE key_id = ?1 AND field IN ({})",
                placeholders.join(", ")
            );
            let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(fields_to_persist.len() + 1);
            params_vec.push(Box::new(key_id));
            for field in &fields_to_persist {
                params_vec.push(Box::new(field.to_string()));
            }
            let refs: Vec<&dyn rusqlite::ToSql> = params_vec.iter().map(|b| b.as_ref()).collect();
            conn.execute(&sql, refs.as_slice())?;
        }

        Ok(results)
    }

    /// HGETDEL - Get values then delete the fields.
    /// Returns per-field: Some(value) or None (if field doesn't exist/expired)
    pub fn hgetdel(&self, key: &str, fields: &[&str]) -> Result<Vec<Option<Vec<u8>>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![None; fields.len()]),
        };

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<Vec<Option<Vec<u8>>>> {

        // Batch SELECT with IN clause
        let placeholders: Vec<String> = (0..fields.len()).map(|i| format!("?{}", i + 2)).collect();
        let now_idx = fields.len() + 2;
        let select_sql = format!(
            "SELECT field, value FROM hashes WHERE key_id = ?1 AND field IN ({}) AND (expire_at IS NULL OR expire_at > ?{})",
            placeholders.join(", "), now_idx
        );

        let mut select_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(fields.len() + 2);
        select_params.push(Box::new(key_id));
        for field in fields {
            select_params.push(Box::new(field.to_string()));
        }
        select_params.push(Box::new(now));
        let select_refs: Vec<&dyn rusqlite::ToSql> = select_params.iter().map(|b| b.as_ref()).collect();

        let mut stmt = conn.prepare(&select_sql)?;
        let rows: Vec<(String, Vec<u8>)> = stmt
            .query_map(select_refs.as_slice(), |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();
        drop(stmt);

        let mut field_map: std::collections::HashMap<String, Vec<u8>> =
            std::collections::HashMap::with_capacity(rows.len());
        for (field, value) in rows {
            field_map.insert(field, value);
        }

        // Collect found fields for batch delete
        let found_fields: Vec<&str> = fields.iter().filter(|f| field_map.contains_key(**f)).copied().collect();

        // Batch DELETE found fields
        if !found_fields.is_empty() {
            let del_placeholders: Vec<String> = (0..found_fields.len()).map(|i| format!("?{}", i + 2)).collect();
            let del_sql = format!(
                "DELETE FROM hashes WHERE key_id = ?1 AND field IN ({})",
                del_placeholders.join(", ")
            );
            let mut del_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(found_fields.len() + 1);
            del_params.push(Box::new(key_id));
            for field in &found_fields {
                del_params.push(Box::new(field.to_string()));
            }
            let del_refs: Vec<&dyn rusqlite::ToSql> = del_params.iter().map(|b| b.as_ref()).collect();
            conn.execute(&del_sql, del_refs.as_slice())?;
        }

        // Build results in original field order
        let results: Vec<Option<Vec<u8>>> = fields.iter().map(|f| field_map.remove(*f)).collect();

        // Clean up + version bump
        if !found_fields.is_empty() {
            let remaining: i64 = conn.query_row(
                "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2)",
                params![key_id, now],
                |row| row.get(0),
            )?;

            if remaining == 0 {
                conn.execute("DELETE FROM hashes WHERE key_id = ?1", params![key_id])?;
                conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
            } else {
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;
            }
        }

        Ok(results)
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

    /// HGETEX - Get values then set/clear TTL on the fields.
    /// expire_at_ms: None (no TTL change) or Some(ms) where 0 means PERSIST (remove TTL),
    ///               positive value is absolute expiration in ms since epoch
    /// Returns per-field: Some(value) or None
    pub fn hgetex(&self, key: &str, fields: &[&str], expire_at_ms: Option<i64>) -> Result<Vec<Option<Vec<u8>>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![None; fields.len()]),
        };

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<Vec<Option<Vec<u8>>>> {

        let mut results = Vec::with_capacity(fields.len());

        for field in fields {
            let value: Option<Vec<u8>> = conn.query_row(
                "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2 AND (expire_at IS NULL OR expire_at > ?3)",
                params![key_id, field, now],
                |row| row.get(0),
            ).optional()?;

            if value.is_some() {
                // Apply TTL change
                match expire_at_ms {
                    None => {
                        // No TTL change
                    }
                    Some(0) => {
                        // PERSIST - remove TTL
                        conn.execute(
                            "UPDATE hashes SET expire_at = NULL WHERE key_id = ?1 AND field = ?2",
                            params![key_id, field],
                        )?;
                    }
                    Some(expire) => {
                        if expire <= now {
                            // Expiration is in the past - delete
                            conn.execute(
                                "DELETE FROM hashes WHERE key_id = ?1 AND field = ?2",
                                params![key_id, field],
                            )?;
                        } else {
                            conn.execute(
                                "UPDATE hashes SET expire_at = ?1 WHERE key_id = ?2 AND field = ?3",
                                params![expire, key_id, field],
                            )?;
                        }
                    }
                }
            }

            results.push(value);
        }

        // Clean up hash key if all fields are now gone
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND (expire_at IS NULL OR expire_at > ?2)",
            params![key_id, now],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM hashes WHERE key_id = ?1", params![key_id])?;
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        }

        Ok(results)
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

    /// HSETEX - HSET with per-field TTL.
    /// Sets field-value pairs with an expiration on each field.
    /// Returns the number of new fields added.
    pub fn hsetex(&self, key: &str, pairs: &[(&str, &[u8])], expire_at_ms: i64) -> Result<i64> {
        if pairs.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Deduplicate fields - last occurrence wins (Redis behavior)
        let mut unique_fields: std::collections::HashMap<&str, &[u8]> = std::collections::HashMap::new();
        let mut order: Vec<&str> = Vec::new();
        for (field, value) in pairs {
            if !unique_fields.contains_key(field) {
                order.push(field);
            }
            unique_fields.insert(field, value);
        }
        let deduped: Vec<(&str, &[u8])> = order.iter().map(|f| (*f, unique_fields[f])).collect();

        // Count existing non-expired fields
        let placeholders: Vec<String> = (0..deduped.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");
        let now_idx = deduped.len() + 2;

        let count_sql = format!(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND field IN ({}) AND (expire_at IS NULL OR expire_at > ?{})",
            in_clause, now_idx
        );

        let mut count_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(deduped.len() + 2);
        count_params.push(Box::new(key_id));
        for (field, _) in &deduped {
            count_params.push(Box::new(field.to_string()));
        }
        count_params.push(Box::new(now));
        let count_refs: Vec<&dyn rusqlite::ToSql> =
            count_params.iter().map(|b| b.as_ref()).collect();

        let existing_count: i64 = conn
            .query_row(&count_sql, count_refs.as_slice(), |row| row.get(0))
            .unwrap_or(0);

        // Batch insert/update all fields with the given expire_at
        {
            let mut stmt = conn.prepare_cached(
                "INSERT INTO hashes (key_id, field, value, expire_at) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value, expire_at = excluded.expire_at",
            )?;

            for (field, value) in &deduped {
                stmt.execute(params![key_id, field, value, expire_at_ms])?;
            }
        }

        let new_fields = deduped.len() as i64 - existing_count;

        // Update key timestamp and version
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(new_fields)
    }
}
