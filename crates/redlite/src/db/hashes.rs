//! Hash Operations
//!
//! This module implements Redis hash commands: HSET, HGET, HMGET, HGETALL,
//! HDEL, HEXISTS, HKEYS, HVALS, HLEN, HINCRBY, HINCRBYFLOAT, HSETNX, HSCAN.

use rusqlite::{params, Connection};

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

        // Count existing fields (using deduplicated list)
        let placeholders: Vec<String> = (0..deduped.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let count_sql = format!(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1 AND field IN ({})",
            in_clause
        );

        let mut count_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(deduped.len() + 1);
        count_params.push(Box::new(key_id));
        for (field, _) in &deduped {
            count_params.push(Box::new(field.to_string()));
        }
        let count_refs: Vec<&dyn rusqlite::ToSql> =
            count_params.iter().map(|b| b.as_ref()).collect();

        let existing_count: i64 = conn
            .query_row(&count_sql, count_refs.as_slice(), |row| row.get(0))
            .unwrap_or(0);

        // Batch insert/update all fields using prepared statement
        {
            let mut stmt = conn.prepare_cached(
                "INSERT INTO hashes (key_id, field, value) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value",
            )?;

            for (field, value) in &deduped {
                stmt.execute(params![key_id, field, value])?;
            }
        } // stmt dropped here

        let new_fields = deduped.len() as i64 - existing_count;

        // Update key timestamp and version
        let now = Self::now_ms();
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

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2",
            params![key_id, field],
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

        // Batch optimization: single query with IN clause instead of per-field queries
        let placeholders: Vec<String> = (0..fields.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let sql = format!(
            "SELECT field, value FROM hashes WHERE key_id = ?1 AND field IN ({})",
            in_clause
        );

        // Use write connection (read pool optimization deferred for HMGET due to complexity)
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![None; fields.len()]),
        };

        // Build params: [key_id, field1, field2, ...]
        let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(fields.len() + 1);
        params_vec.push(Box::new(key_id));
        for field in fields {
            params_vec.push(Box::new(field.to_string()));
        }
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

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };

        let mut stmt = conn.prepare("SELECT field, value FROM hashes WHERE key_id = ?1")?;
        let rows = stmt.query_map(params![key_id], |row| {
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

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let placeholders: String = (0..fields.len())
            .map(|i| format!("?{}", i + 2))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "DELETE FROM hashes WHERE key_id = ?1 AND field IN ({})",
            placeholders
        );

        let mut stmt = conn.prepare(&sql)?;

        let mut params_vec: Vec<&dyn rusqlite::ToSql> = vec![&key_id];
        for field in fields {
            params_vec.push(field);
        }

        let count = stmt.execute(params_vec.as_slice())?;

        // Check if hash is now empty and delete key if so
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        }

        Ok(count as i64)
    }

    /// HEXISTS key field - check if field exists in hash
    pub fn hexists(&self, key: &str, field: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM hashes WHERE key_id = ?1 AND field = ?2",
                params![key_id, field],
                |_| Ok(true),
            )
            .unwrap_or(false);

        Ok(exists)
    }

    /// HKEYS key - get all field names
    pub fn hkeys(&self, key: &str) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };

        let mut stmt = conn.prepare("SELECT field FROM hashes WHERE key_id = ?1")?;
        let rows = stmt.query_map(params![key_id], |row| row.get(0))?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// HVALS key - get all values
    pub fn hvals(&self, key: &str) -> Result<Vec<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(Vec::new()),
        };

        let mut stmt = conn.prepare("SELECT value FROM hashes WHERE key_id = ?1")?;
        let rows = stmt.query_map(params![key_id], |row| row.get(0))?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// HLEN key - get number of fields in hash
    pub fn hlen(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM hashes WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// HINCRBY key field increment - increment hash field by integer
    pub fn hincrby(&self, key: &str, field: &str, increment: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Get current value
        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2",
            params![key_id, field],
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

        // Upsert field
        conn.execute(
            "INSERT INTO hashes (key_id, field, value) VALUES (?1, ?2, ?3)
             ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value",
            params![key_id, field, new_val_bytes],
        )?;

        // Update key timestamp
        let now = Self::now_ms();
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
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Get current value
        let result: std::result::Result<Vec<u8>, _> = conn.query_row(
            "SELECT value FROM hashes WHERE key_id = ?1 AND field = ?2",
            params![key_id, field],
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

        // Upsert field
        conn.execute(
            "INSERT INTO hashes (key_id, field, value) VALUES (?1, ?2, ?3)
             ON CONFLICT(key_id, field) DO UPDATE SET value = excluded.value",
            params![key_id, field, new_val_bytes],
        )?;

        // Update key timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(formatted)
    }

    /// HSETNX key field value - set field only if it doesn't exist
    pub fn hsetnx(&self, key: &str, field: &str, value: &[u8]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_hash_key(&conn, key)?;

        // Check if field exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM hashes WHERE key_id = ?1 AND field = ?2",
                params![key_id, field],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if exists {
            return Ok(false);
        }

        // Insert field
        conn.execute(
            "INSERT INTO hashes (key_id, field, value) VALUES (?1, ?2, ?3)",
            params![key_id, field, value],
        )?;

        // Update key timestamp
        let now = Self::now_ms();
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

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let count = count.unwrap_or(1);
        let allow_repeats = count < 0;
        let limit = count.abs();

        if allow_repeats {
            let mut results = Vec::new();
            for _ in 0..limit {
                let row: std::result::Result<(String, Vec<u8>), _> = conn.query_row(
                    "SELECT field, value FROM hashes WHERE key_id = ?1 ORDER BY RANDOM() LIMIT 1",
                    params![key_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                );
                match row {
                    Ok((field, value)) => {
                        results.push((
                            field,
                            if with_values { Some(value) } else { None },
                        ));
                    }
                    Err(rusqlite::Error::QueryReturnedNoRows) => break,
                    Err(e) => return Err(e.into()),
                }
            }
            Ok(results)
        } else {
            let mut stmt = conn.prepare(
                "SELECT field, value FROM hashes WHERE key_id = ?1 ORDER BY RANDOM() LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![key_id, limit], |row| {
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
    /// Cursor is a base64-encoded string of the last-seen field, or "0" to start from beginning.
    pub fn hscan(
        &self,
        key: &str,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
    ) -> Result<(String, Vec<(String, Vec<u8>)>)> {
        use base64::{engine::general_purpose::STANDARD, Engine};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_hash_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(("0".to_string(), Vec::new())),
        };

        // Decode cursor: "0" means start from beginning, otherwise base64(last_field)
        let last_field = if cursor == "0" || cursor.is_empty() {
            String::new()
        } else {
            match STANDARD.decode(cursor) {
                Ok(bytes) => String::from_utf8(bytes).unwrap_or_default(),
                Err(_) => String::new(),
            }
        };

        let sql = match pattern {
            Some(_) => {
                "SELECT field, value FROM hashes
                 WHERE key_id = ?1 AND field > ?2 AND field GLOB ?3
                 ORDER BY field
                 LIMIT ?4"
            }
            None => {
                "SELECT field, value FROM hashes
                 WHERE key_id = ?1 AND field > ?2
                 ORDER BY field
                 LIMIT ?3"
            }
        };

        let mut stmt = conn.prepare(sql)?;

        let rows: Vec<(String, Vec<u8>)> = match pattern {
            Some(p) => {
                let iter = stmt.query_map(
                    params![key_id, last_field, p, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
            None => {
                let iter = stmt.query_map(
                    params![key_id, last_field, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
        };

        // Calculate next cursor: encode last field or "0" if done
        let next_cursor = if rows.len() < count {
            "0".to_string()
        } else if let Some((last, _)) = rows.last() {
            STANDARD.encode(last.as_bytes())
        } else {
            "0".to_string()
        };

        Ok((next_cursor, rows))
    }
}
