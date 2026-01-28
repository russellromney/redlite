//! Bitmap Operations
//!
//! This module implements Redis bitmap commands: SETBIT, GETBIT, BITCOUNT, BITOP.

use rusqlite::{params, Connection};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::KeyType;

impl Db {
    /// SETBIT key offset value - Set or clear bit at offset, returns previous value
    pub fn setbit(&self, key: &str, offset: u64, value: bool) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        let byte_index = (offset / 8) as usize;
        let bit_index = 7 - (offset % 8) as u8; // Redis counts from MSB

        // Get existing value or create empty
        let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        let (key_id, data) = match key_info {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Key expired - delete inline (atomic, no lock release)
                        conn.execute("DELETE FROM strings WHERE key_id = ?1", params![key_id])?;
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        // Create fresh key while still holding lock
                        let new_key_id = self.create_string_key(&conn, key, now)?;
                        return self.setbit_inner(&conn, new_key_id, byte_index, bit_index, value, vec![]);
                    }
                }
                // Check type
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }
                // Get current value
                let data: Vec<u8> = conn
                    .query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_default();
                (key_id, data)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                // Create new key
                let key_id = self.create_string_key(&conn, key, now)?;
                (key_id, vec![])
            }
            Err(e) => return Err(e.into()),
        };

        self.setbit_inner(&conn, key_id, byte_index, bit_index, value, data)
    }

    fn create_string_key(&self, conn: &Connection, key: &str, now: i64) -> Result<i64> {
        let db = self.selected_db;
        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::String as i32, now],
        )?;
        let key_id: i64 = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        )?;
        conn.execute(
            "INSERT INTO strings (key_id, value) VALUES (?1, ?2)",
            params![key_id, &[] as &[u8]],
        )?;
        Ok(key_id)
    }

    fn setbit_inner(
        &self,
        conn: &Connection,
        key_id: i64,
        byte_index: usize,
        bit_index: u8,
        value: bool,
        mut data: Vec<u8>,
    ) -> Result<i64> {
        // Expand if needed
        if byte_index >= data.len() {
            data.resize(byte_index + 1, 0);
        }

        // Get old bit value
        let old_bit = (data[byte_index] >> bit_index) & 1;

        // Set new bit value
        if value {
            data[byte_index] |= 1 << bit_index;
        } else {
            data[byte_index] &= !(1 << bit_index);
        }

        // Save updated value
        conn.execute(
            "UPDATE strings SET value = ?1 WHERE key_id = ?2",
            params![data, key_id],
        )?;

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(old_bit as i64)
    }

    /// GETBIT key offset - Get bit value at offset
    pub fn getbit(&self, key: &str, offset: u64) -> Result<i64> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock().unwrap_or_else(|e| e.into_inner());
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            &*write_guard
        };

        let db = self.selected_db;
        let now = Self::now_ms();

        let byte_index = (offset / 8) as usize;
        let bit_index = 7 - (offset % 8) as u8;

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
                        return Ok(0);
                    }
                }
                // Check type
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }
                // Get value
                let data: Vec<u8> = conn
                    .query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_default();

                if byte_index >= data.len() {
                    return Ok(0);
                }

                Ok(((data[byte_index] >> bit_index) & 1) as i64)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// BITCOUNT key [start end] - Count set bits in string
    pub fn bitcount(&self, key: &str, start: Option<i64>, end: Option<i64>) -> Result<i64> {
        // Use read pool for concurrent reads (WAL mode)
        let conn_guard;
        let write_guard;
        let conn: &Connection = if let Some(idx) = self.get_read_conn_index() {
            conn_guard = self.core.read_pool[idx].lock().unwrap_or_else(|e| e.into_inner());
            &*conn_guard
        } else {
            write_guard = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            &*write_guard
        };

        let db = self.selected_db;
        let now = Self::now_ms();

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
                        return Ok(0);
                    }
                }
                // Check type
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }
                // Get value
                let data: Vec<u8> = conn
                    .query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_default();

                if data.is_empty() {
                    return Ok(0);
                }

                let len = data.len() as i64;
                let (start_idx, end_idx) = match (start, end) {
                    (Some(s), Some(e)) => {
                        let s = if s < 0 { (len + s).max(0) } else { s.min(len) };
                        let e = if e < 0 { (len + e).max(-1) } else { e.min(len - 1) };
                        (s as usize, (e + 1) as usize)
                    }
                    _ => (0, data.len()),
                };

                if start_idx >= end_idx || start_idx >= data.len() {
                    return Ok(0);
                }

                let count: i64 = data[start_idx..end_idx.min(data.len())]
                    .iter()
                    .map(|b| b.count_ones() as i64)
                    .sum();

                Ok(count)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// BITOP operation destkey key [key ...] - Perform bitwise operation
    pub fn bitop(&self, op: &str, destkey: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Err(KvError::InvalidArgument(
                "BITOP requires at least one source key".into(),
            ));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Get all source values
        let mut values: Vec<Vec<u8>> = Vec::with_capacity(keys.len());
        let mut max_len = 0usize;

        for key in keys {
            let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
                "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
                params![db, key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            );

            let data = match key_info {
                Ok((key_id, key_type, expire_at)) => {
                    if let Some(exp) = expire_at {
                        if exp <= now {
                            vec![]
                        } else if key_type != KeyType::String as i32 {
                            return Err(KvError::WrongType);
                        } else {
                            conn.query_row(
                                "SELECT value FROM strings WHERE key_id = ?1",
                                params![key_id],
                                |row| row.get(0),
                            )
                            .unwrap_or_default()
                        }
                    } else if key_type != KeyType::String as i32 {
                        return Err(KvError::WrongType);
                    } else {
                        conn.query_row(
                            "SELECT value FROM strings WHERE key_id = ?1",
                            params![key_id],
                            |row| row.get(0),
                        )
                        .unwrap_or_default()
                    }
                }
                Err(rusqlite::Error::QueryReturnedNoRows) => vec![],
                Err(e) => return Err(e.into()),
            };
            max_len = max_len.max(data.len());
            values.push(data);
        }

        // NOT operation only takes one key
        let op_upper = op.to_uppercase();
        if op_upper == "NOT" && keys.len() != 1 {
            return Err(KvError::InvalidArgument(
                "BITOP NOT requires exactly one source key".into(),
            ));
        }

        // Perform operation
        let result: Vec<u8> = match op_upper.as_str() {
            "AND" => {
                let mut result = vec![0xFFu8; max_len];
                for val in &values {
                    for (i, byte) in result.iter_mut().enumerate() {
                        *byte &= val.get(i).copied().unwrap_or(0);
                    }
                }
                result
            }
            "OR" => {
                let mut result = vec![0u8; max_len];
                for val in &values {
                    for (i, byte) in result.iter_mut().enumerate() {
                        *byte |= val.get(i).copied().unwrap_or(0);
                    }
                }
                result
            }
            "XOR" => {
                let mut result = vec![0u8; max_len];
                for val in &values {
                    for (i, byte) in result.iter_mut().enumerate() {
                        *byte ^= val.get(i).copied().unwrap_or(0);
                    }
                }
                result
            }
            "NOT" => values[0].iter().map(|b| !b).collect(),
            _ => {
                return Err(KvError::InvalidArgument(format!(
                    "Unknown BITOP operation: {}",
                    op
                )))
            }
        };

        let result_len = result.len() as i64;

        // Store result
        drop(conn);
        self.set(destkey, &result, None)?;

        Ok(result_len)
    }
}
