//! Bitmap Operations
//!
//! This module implements Redis bitmap commands: SETBIT, GETBIT, BITCOUNT, BITOP.

use rusqlite::{params, Connection};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::{BitfieldEncoding, BitfieldOp, BitfieldOverflow, KeyType};

impl Db {
    /// SETBIT key offset value - Set or clear bit at offset, returns previous value
    pub fn setbit(&self, key: &str, offset: u64, value: bool) -> Result<i64> {
        // Redis limits bit offset to 2^32-1 (512MB string)
        if offset > 4_294_967_295 {
            return Err(KvError::Other("bit offset is not an integer or out of range".into()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        let byte_index = (offset / 8) as usize;
        let bit_index = 7 - (offset % 8) as u8; // Redis counts from MSB

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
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
                            // Key expired - delete and recreate
                            conn.execute("DELETE FROM strings WHERE key_id = ?1", params![key_id])?;
                            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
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
        })();

        match &result {
            Ok(_) => conn.execute_batch("COMMIT")?,
            Err(_) => { let _ = conn.execute_batch("ROLLBACK"); }
        }
        result
    }

    fn create_string_key(&self, conn: &Connection, key: &str, now: i64) -> Result<i64> {
        let db = self.selected_db;
        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::String as i32, now],
        )?;
        let key_id = conn.last_insert_rowid();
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
        // Redis limits bit offset to 2^32-1 (512MB string)
        if offset > 4_294_967_295 {
            return Err(KvError::Other("bit offset is not an integer or out of range".into()));
        }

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
        self.bitcount_ex(key, start, end, false)
    }

    /// BITCOUNT with optional BIT/BYTE unit (Redis 7.0+)
    /// When use_bit_range is true, start/end are bit positions instead of byte positions.
    pub fn bitcount_ex(&self, key: &str, start: Option<i64>, end: Option<i64>, use_bit_range: bool) -> Result<i64> {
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

                if use_bit_range {
                    // BIT mode: start/end are bit positions (MSB-first)
                    let total_bits = data.len() as i64 * 8;
                    let (start_resolved, end_resolved) = match (start, end) {
                        (Some(s), Some(e)) => {
                            let s = if s < 0 { (total_bits + s).max(0) } else { s.min(total_bits) };
                            let e = if e < 0 { total_bits + e } else { e.min(total_bits - 1) };
                            (s, e)
                        }
                        _ => (0, total_bits - 1),
                    };

                    if end_resolved < 0 || start_resolved > end_resolved || start_resolved >= total_bits {
                        return Ok(0);
                    }
                    let start_bit = start_resolved as usize;
                    let end_bit = end_resolved as usize;

                    let mut count: i64 = 0;
                    for bit_pos in start_bit..=end_bit {
                        let byte_idx = bit_pos / 8;
                        let bit_idx = 7 - (bit_pos % 8); // MSB-first
                        if byte_idx < data.len() && (data[byte_idx] >> bit_idx) & 1 == 1 {
                            count += 1;
                        }
                    }
                    Ok(count)
                } else {
                    // BYTE mode (default): start/end are byte positions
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
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// BITPOS key bit [start [end [BYTE | BIT]]] - Find first bit set or clear in a string
    /// Returns the position of the first bit set to `bit` (0 or 1).
    /// Returns -1 if the bit is not found within the range.
    pub fn bitpos(
        &self,
        key: &str,
        bit: bool,
        start: Option<i64>,
        end: Option<i64>,
        use_bit_range: bool,
    ) -> Result<i64> {
        // Use read pool for concurrent reads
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
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // For bit=0 on non-existent key, Redis returns 0
                        // For bit=1 on non-existent key, Redis returns -1
                        return Ok(if bit { -1 } else { 0 });
                    }
                }
                if key_type != KeyType::String as i32 {
                    return Err(KvError::WrongType);
                }

                let data: Vec<u8> = conn
                    .query_row(
                        "SELECT value FROM strings WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_default();

                if data.is_empty() {
                    return Ok(if bit { -1 } else { 0 });
                }

                if use_bit_range {
                    // BIT mode: start/end are bit positions
                    let total_bits = (data.len() * 8) as i64;
                    let start_bit = match start {
                        Some(s) if s < 0 => (total_bits + s).max(0) as usize,
                        Some(s) => s.min(total_bits) as usize,
                        None => 0,
                    };
                    let end_bit_resolved = match end {
                        Some(e) if e < 0 => total_bits + e,
                        Some(e) => e.min(total_bits - 1),
                        None => total_bits - 1,
                    };

                    if end_bit_resolved < 0 || start_bit > end_bit_resolved as usize || start_bit >= total_bits as usize {
                        return Ok(-1);
                    }
                    let end_bit = end_bit_resolved as usize;

                    for bit_pos in start_bit..=end_bit {
                        let byte_idx = bit_pos / 8;
                        let bit_idx = 7 - (bit_pos % 8);
                        if byte_idx < data.len() {
                            let is_set = (data[byte_idx] >> bit_idx) & 1 == 1;
                            if is_set == bit {
                                return Ok(bit_pos as i64);
                            }
                        }
                    }
                    Ok(-1)
                } else {
                    // BYTE mode (default): start/end are byte positions
                    let len = data.len() as i64;
                    let has_explicit_end = end.is_some();
                    let start_byte = match start {
                        Some(s) if s < 0 => (len + s).max(0) as usize,
                        Some(s) => s.min(len) as usize,
                        None => 0,
                    };
                    let end_byte_resolved = match end {
                        Some(e) if e < 0 => len + e,
                        Some(e) => e.min(len - 1),
                        None => len - 1,
                    };

                    // Special case: looking for 0 bit without explicit end
                    // Redis returns the first bit past the string even if start >= len
                    if !bit && !has_explicit_end && start_byte >= data.len() {
                        return Ok(data.len() as i64 * 8);
                    }

                    if end_byte_resolved < 0 || start_byte > end_byte_resolved as usize || start_byte >= data.len() {
                        return Ok(-1);
                    }
                    let end_byte = end_byte_resolved as usize;

                    let slice = &data[start_byte..=end_byte.min(data.len() - 1)];

                    for (byte_offset, &byte) in slice.iter().enumerate() {
                        let target_byte = if bit { byte } else { !byte };
                        if target_byte != 0 {
                            // Find the first set bit in target_byte (MSB first)
                            let bit_in_byte = 7 - (target_byte.leading_zeros() as usize);
                            let abs_bit_pos = (start_byte + byte_offset) * 8 + (7 - bit_in_byte);
                            return Ok(abs_bit_pos as i64);
                        }
                    }

                    // Special case: looking for 0 bit without explicit end
                    // Redis returns the first bit past the string if all bits are 1
                    if !bit && !has_explicit_end {
                        return Ok((end_byte as i64 + 1) * 8);
                    }

                    Ok(-1)
                }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                Ok(if bit { -1 } else { 0 })
            }
            Err(e) => Err(e.into()),
        }
    }

    /// BITFIELD key [GET type offset] [SET type offset value] [INCRBY type offset increment] [OVERFLOW WRAP|SAT|FAIL]
    /// Perform arbitrary bitfield integer operations on strings
    pub fn bitfield(&self, key: &str, ops: &[BitfieldOp]) -> Result<Vec<Option<i64>>> {
        if ops.is_empty() {
            return Ok(vec![]);
        }

        // GET-only ops on non-existent key can be handled without a transaction
        let has_write = ops.iter().any(|op| matches!(op, BitfieldOp::Set { .. } | BitfieldOp::IncrBy { .. }));

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        if has_write {
            conn.execute_batch("BEGIN IMMEDIATE")?;
        }

        let result = (|| -> Result<Vec<Option<i64>>> {
            // Get or create the string value
            let key_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
                "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
                params![db, key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            );

            let (key_id, mut data) = match key_info {
                Ok((key_id, key_type, expire_at)) => {
                    if let Some(exp) = expire_at {
                        if exp <= now {
                            conn.execute("DELETE FROM strings WHERE key_id = ?1", params![key_id])?;
                            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                            let new_key_id = self.create_string_key(&conn, key, now)?;
                            (new_key_id, vec![])
                        } else if key_type != KeyType::String as i32 {
                            return Err(KvError::WrongType);
                        } else {
                            let data: Vec<u8> = conn
                                .query_row("SELECT value FROM strings WHERE key_id = ?1", params![key_id], |row| row.get(0))
                                .unwrap_or_default();
                            (key_id, data)
                        }
                    } else if key_type != KeyType::String as i32 {
                        return Err(KvError::WrongType);
                    } else {
                        let data: Vec<u8> = conn
                            .query_row("SELECT value FROM strings WHERE key_id = ?1", params![key_id], |row| row.get(0))
                            .unwrap_or_default();
                        (key_id, data)
                    }
                }
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    if has_write {
                        let key_id = self.create_string_key(&conn, key, now)?;
                        (key_id, vec![])
                    } else {
                        // GET-only operations on non-existent key return 0s
                        let results = ops.iter().filter_map(|op| {
                            match op {
                                BitfieldOp::Get { .. } => Some(Some(0)),
                                BitfieldOp::Overflow { .. } => None,
                                _ => None,
                            }
                        }).collect();
                        return Ok(results);
                    }
                }
                Err(e) => return Err(e.into()),
            };

            let mut results = Vec::new();
            let mut overflow_mode = BitfieldOverflow::Wrap;
            let mut modified = false;

            for op in ops {
                match op {
                    BitfieldOp::Get { encoding, offset } => {
                        let val = Self::bitfield_read(&data, encoding, *offset);
                        results.push(Some(val));
                    }
                    BitfieldOp::Set { encoding, offset, value } => {
                        let old_val = Self::bitfield_read(&data, encoding, *offset);
                        Self::bitfield_ensure_size(&mut data, encoding, *offset);
                        Self::bitfield_write(&mut data, encoding, *offset, *value);
                        results.push(Some(old_val));
                        modified = true;
                    }
                    BitfieldOp::IncrBy { encoding, offset, increment } => {
                        let current = Self::bitfield_read(&data, encoding, *offset);
                        let new_val = Self::bitfield_apply_overflow(current, *increment, encoding, &overflow_mode);

                        match new_val {
                            Some(val) => {
                                Self::bitfield_ensure_size(&mut data, encoding, *offset);
                                Self::bitfield_write(&mut data, encoding, *offset, val);
                                results.push(Some(val));
                                modified = true;
                            }
                            None => {
                                // OVERFLOW FAIL: don't modify, return nil
                                results.push(None);
                            }
                        }
                    }
                    BitfieldOp::Overflow { mode } => {
                        overflow_mode = *mode;
                    }
                }
            }

            if modified {
                conn.execute(
                    "UPDATE strings SET value = ?1 WHERE key_id = ?2",
                    params![data, key_id],
                )?;
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;
            }

            Ok(results)
        })();

        if has_write {
            match &result {
                Ok(_) => conn.execute_batch("COMMIT")?,
                Err(_) => { let _ = conn.execute_batch("ROLLBACK"); }
            }
        }
        result
    }

    /// Read an integer from the bitfield at the given bit offset
    fn bitfield_read(data: &[u8], encoding: &BitfieldEncoding, bit_offset: u64) -> i64 {
        let bits = encoding.bits as u64;
        let mut val: u64 = 0;

        for i in 0..bits {
            let abs_bit = bit_offset + i;
            let byte_idx = (abs_bit / 8) as usize;
            let bit_idx = 7 - (abs_bit % 8);

            if byte_idx < data.len() && (data[byte_idx] >> bit_idx) & 1 == 1 {
                val |= 1u64 << (bits - 1 - i);
            }
        }

        if encoding.signed {
            // Sign-extend
            let sign_bit = 1u64 << (bits - 1);
            if val & sign_bit != 0 {
                // Negative: extend sign bits
                let mask = !((1u64 << bits) - 1);
                (val | mask) as i64
            } else {
                val as i64
            }
        } else {
            val as i64
        }
    }

    /// Ensure data buffer is large enough for the field
    fn bitfield_ensure_size(data: &mut Vec<u8>, encoding: &BitfieldEncoding, bit_offset: u64) {
        let last_bit = bit_offset + encoding.bits as u64;
        let needed_bytes = ((last_bit + 7) / 8) as usize;
        if data.len() < needed_bytes {
            data.resize(needed_bytes, 0);
        }
    }

    /// Write an integer to the bitfield at the given bit offset
    fn bitfield_write(data: &mut [u8], encoding: &BitfieldEncoding, bit_offset: u64, value: i64) {
        let bits = encoding.bits as u64;
        let val = value as u64;

        for i in 0..bits {
            let abs_bit = bit_offset + i;
            let byte_idx = (abs_bit / 8) as usize;
            let bit_idx = 7 - (abs_bit % 8);

            if byte_idx < data.len() {
                if (val >> (bits - 1 - i)) & 1 == 1 {
                    data[byte_idx] |= 1 << bit_idx;
                } else {
                    data[byte_idx] &= !(1 << bit_idx);
                }
            }
        }
    }

    /// Apply overflow semantics to an increment operation
    fn bitfield_apply_overflow(
        current: i64,
        increment: i64,
        encoding: &BitfieldEncoding,
        overflow: &BitfieldOverflow,
    ) -> Option<i64> {
        let bits = encoding.bits;

        if encoding.signed {
            let min = -(1i64 << (bits - 1));
            let max = (1i64 << (bits - 1)) - 1;
            let result = current as i128 + increment as i128;

            match overflow {
                BitfieldOverflow::Wrap => {
                    let range = 1i128 << bits;
                    let mut wrapped = result % range;
                    if wrapped > max as i128 {
                        wrapped -= range;
                    } else if wrapped < min as i128 {
                        wrapped += range;
                    }
                    Some(wrapped as i64)
                }
                BitfieldOverflow::Sat => {
                    Some(result.clamp(min as i128, max as i128) as i64)
                }
                BitfieldOverflow::Fail => {
                    if result < min as i128 || result > max as i128 {
                        None
                    } else {
                        Some(result as i64)
                    }
                }
            }
        } else {
            let max = if bits >= 64 { u64::MAX } else { (1u64 << bits) - 1 };
            let current_u = current as u64 & max;
            let result = current_u as i128 + increment as i128;

            match overflow {
                BitfieldOverflow::Wrap => {
                    let range = if bits >= 64 { u64::MAX as i128 + 1 } else { 1i128 << bits };
                    let mut wrapped = result % range;
                    if wrapped < 0 {
                        wrapped += range;
                    }
                    Some(wrapped as i64)
                }
                BitfieldOverflow::Sat => {
                    Some(result.clamp(0, max as i128) as i64)
                }
                BitfieldOverflow::Fail => {
                    if result < 0 || result > max as i128 {
                        None
                    } else {
                        Some(result as i64)
                    }
                }
            }
        }
    }

    /// BITOP operation destkey key [key ...] - Perform bitwise operation
    pub fn bitop(&self, op: &str, destkey: &str, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Err(KvError::InvalidArgument(
                "BITOP requires at least one source key".into(),
            ));
        }

        // Check NOT key count BEFORE reading any data (Redis error prioritization)
        let op_upper = op.to_uppercase();
        if op_upper == "NOT" && keys.len() != 1 {
            return Err(KvError::InvalidArgument(
                "BITOP NOT requires exactly one source key".into(),
            ));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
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

            // Perform operation
            let computed: Vec<u8> = match op_upper.as_str() {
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

            let result_len = computed.len() as i64;

            // Store result directly (atomic with source reads)
            let dest_info: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
                "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
                params![db, destkey],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            );

            match dest_info {
                Ok((key_id, key_type, expire_at)) => {
                    let expired = expire_at.map_or(false, |e| e <= now);
                    if expired || key_type != KeyType::String as i32 {
                        // Delete old key (wrong type or expired) and recreate
                        // ON DELETE CASCADE handles data table cleanup
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        let new_key_id = self.create_string_key(&conn, destkey, now)?;
                        conn.execute(
                            "UPDATE strings SET value = ?1 WHERE key_id = ?2",
                            params![computed, new_key_id],
                        )?;
                    } else {
                        conn.execute(
                            "UPDATE strings SET value = ?1 WHERE key_id = ?2",
                            params![computed, key_id],
                        )?;
                        conn.execute(
                            "UPDATE keys SET updated_at = ?1, version = version + 1, expire_at = NULL WHERE id = ?2",
                            params![now, key_id],
                        )?;
                    }
                }
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    let new_key_id = self.create_string_key(&conn, destkey, now)?;
                    conn.execute(
                        "UPDATE strings SET value = ?1 WHERE key_id = ?2",
                        params![computed, new_key_id],
                    )?;
                }
                Err(e) => return Err(e.into()),
            }

            Ok(result_len)
        })();

        match &result {
            Ok(_) => conn.execute_batch("COMMIT")?,
            Err(_) => { let _ = conn.execute_batch("ROLLBACK"); }
        }
        result
    }
}
