//! Probabilistic Data Structures
//!
//! This module implements HyperLogLog and Bloom Filter commands.

use rusqlite::{params, Connection, OptionalExtension};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::KeyType;

impl Db {
    pub fn pfadd(&self, key: &str, elements: &[&[u8]]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let key_id = self.get_or_create_hll_key(&conn, key)?;

        // Get or create registers
        let mut registers: Vec<u8> = conn
            .query_row(
                "SELECT registers FROM hll WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )
            .unwrap_or_else(|_| vec![0u8; Self::HLL_M]);

        // Track if any register was updated
        let mut modified = false;

        for element in elements {
            let (index, count) = Self::hll_hash(element);
            if count > registers[index] {
                registers[index] = count;
                modified = true;
            }
        }

        if modified {
            // Update or insert registers
            conn.execute(
                "INSERT INTO hll (key_id, registers) VALUES (?1, ?2)
                 ON CONFLICT(key_id) DO UPDATE SET registers = excluded.registers",
                params![key_id, registers],
            )?;
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(modified)
    }

    /// PFCOUNT key [key ...] - Get cardinality estimate
    /// If multiple keys, returns cardinality of their union
    pub fn pfcount(&self, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        if keys.len() == 1 {
            // Single key - simple case
            let key_id = match self.get_hll_key_id(&conn, keys[0])? {
                Some(id) => id,
                None => return Ok(0),
            };

            let registers: Vec<u8> = conn
                .query_row(
                    "SELECT registers FROM hll WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get(0),
                )
                .unwrap_or_else(|_| vec![0u8; Self::HLL_M]);

            return Ok(Self::hll_estimate(&registers).round() as i64);
        }

        // Multiple keys - merge and estimate
        let mut merged = vec![0u8; Self::HLL_M];

        for key in keys {
            if let Some(key_id) = self.get_hll_key_id(&conn, key)? {
                let registers: Vec<u8> = conn
                    .query_row(
                        "SELECT registers FROM hll WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_else(|_| vec![0u8; Self::HLL_M]);

                for (i, &r) in registers.iter().enumerate() {
                    merged[i] = merged[i].max(r);
                }
            }
        }

        Ok(Self::hll_estimate(&merged).round() as i64)
    }

    /// PFMERGE destkey sourcekey [sourcekey ...] - Merge HLLs into destination
    pub fn pfmerge(&self, dest: &str, sources: &[&str]) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        // Initialize merged registers
        let mut merged = vec![0u8; Self::HLL_M];

        // Merge all source HLLs
        for source in sources {
            if let Some(key_id) = self.get_hll_key_id(&conn, source)? {
                let registers: Vec<u8> = conn
                    .query_row(
                        "SELECT registers FROM hll WHERE key_id = ?1",
                        params![key_id],
                        |row| row.get(0),
                    )
                    .unwrap_or_else(|_| vec![0u8; Self::HLL_M]);

                for (i, &r) in registers.iter().enumerate() {
                    merged[i] = merged[i].max(r);
                }
            }
        }

        // Create or update destination
        let dest_key_id = self.get_or_create_hll_key(&conn, dest)?;

        conn.execute(
            "INSERT INTO hll (key_id, registers) VALUES (?1, ?2)
             ON CONFLICT(key_id) DO UPDATE SET registers = excluded.registers",
            params![dest_key_id, merged],
        )?;
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, dest_key_id],
        )?;

        Ok(())
    }

    // ========================================================================
    // Bloom Filter Commands (Probabilistic Set Membership)
    // ========================================================================

    /// Calculate optimal Bloom filter parameters
    /// Returns (bit_array_size, num_hash_functions)
    fn bf_optimal_params(error_rate: f64, capacity: i64) -> (usize, usize) {
        let n = capacity as f64;
        let p = error_rate;
        // m = -n * ln(p) / (ln(2)^2)
        let m = (-n * p.ln() / (2f64.ln().powi(2))).ceil() as usize;
        // k = (m / n) * ln(2)
        let k = ((m as f64 / n) * 2f64.ln()).ceil() as usize;
        (m.max(8), k.max(1)) // Minimum 1 byte and 1 hash
    }

    /// Get hash indices for an item using double hashing
    fn bf_get_indices(item: &[u8], size: usize, num_hashes: usize) -> Vec<usize> {
        use std::hash::{Hash, Hasher};
        use std::collections::hash_map::DefaultHasher;

        // First hash
        let mut hasher1 = DefaultHasher::new();
        item.hash(&mut hasher1);
        let h1 = hasher1.finish() as usize;

        // Second hash (with salt)
        let mut hasher2 = DefaultHasher::new();
        item.hash(&mut hasher2);
        0x01u8.hash(&mut hasher2);
        let h2 = hasher2.finish() as usize;

        (0..num_hashes)
            .map(|i| (h1.wrapping_add(i.wrapping_mul(h2))) % size)
            .collect()
    }

    /// Create Bloom filter key helper
    fn create_bf_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();
        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::BloomFilter as i32, now],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// Get Bloom filter key_id if it exists
    fn get_bf_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                if key_type != KeyType::BloomFilter as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// BF.RESERVE key error_rate capacity - Create a Bloom filter
    pub fn bf_reserve(&self, key: &str, error_rate: f64, capacity: i64) -> Result<()> {
        if error_rate <= 0.0 || error_rate >= 1.0 {
            return Err(KvError::InvalidArgument("error_rate must be between 0 and 1".into()));
        }
        if capacity <= 0 {
            return Err(KvError::InvalidArgument("capacity must be positive".into()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        // Check if key exists
        let existing: std::result::Result<i64, _> = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        );

        if existing.is_ok() {
            return Err(KvError::Other("key already exists".into()));
        }

        // Calculate parameters
        let (size, num_hashes) = Self::bf_optimal_params(error_rate, capacity);
        let byte_size = (size + 7) / 8; // Round up to bytes
        let bits = vec![0u8; byte_size];

        // Create key
        let key_id = self.create_bf_key(&conn, key)?;

        // Create filter
        conn.execute(
            "INSERT INTO bloom_filters (key_id, bits, size, num_hashes, capacity, error_rate, items_added)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)",
            params![key_id, bits, size as i64, num_hashes as i64, capacity, error_rate],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(())
    }

    /// BF.ADD key item - Add an item to the filter
    /// Returns true if the item was newly added (wasn't already possibly present)
    pub fn bf_add(&self, key: &str, item: &[u8]) -> Result<bool> {
        let results = self.bf_madd(key, &[item])?;
        Ok(results.first().copied().unwrap_or(false))
    }

    /// BF.MADD key item [item ...] - Add multiple items
    /// Returns a vec of bools, true for each newly added item
    pub fn bf_madd(&self, key: &str, items: &[&[u8]]) -> Result<Vec<bool>> {
        // First check if key exists, auto-create if needed
        {
            let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
            if self.get_bf_key_id(&conn, key)?.is_none() {
                drop(conn);
                // Auto-create with default params (1% error, 1000 capacity)
                self.bf_reserve(key, 0.01, 1000)?;
            }
        }

        // Now operate on the filter
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = self.get_bf_key_id(&conn, key)?.ok_or(KvError::NotFound)?;

        // Get filter data
        let (mut bits, size, num_hashes): (Vec<u8>, i64, i64) = conn.query_row(
            "SELECT bits, size, num_hashes FROM bloom_filters WHERE key_id = ?1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;

        let size = size as usize;
        let num_hashes = num_hashes as usize;
        let mut results = Vec::with_capacity(items.len());
        let mut any_added = false;

        for item in items {
            let indices = Self::bf_get_indices(item, size, num_hashes);

            // Check if already present
            let was_present = indices.iter().all(|&idx| {
                let byte_idx = idx / 8;
                let bit_idx = idx % 8;
                byte_idx < bits.len() && (bits[byte_idx] & (1 << bit_idx)) != 0
            });

            if was_present {
                results.push(false);
            } else {
                // Set all bits
                for idx in indices {
                    let byte_idx = idx / 8;
                    let bit_idx = idx % 8;
                    if byte_idx < bits.len() {
                        bits[byte_idx] |= 1 << bit_idx;
                    }
                }
                results.push(true);
                any_added = true;
            }
        }

        if any_added {
            let added_count = results.iter().filter(|&&x| x).count() as i64;
            conn.execute(
                "UPDATE bloom_filters SET bits = ?1, items_added = items_added + ?2 WHERE key_id = ?3",
                params![bits, added_count, key_id],
            )?;
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(results)
    }

    /// BF.EXISTS key item - Check if item possibly exists
    pub fn bf_exists(&self, key: &str, item: &[u8]) -> Result<bool> {
        let results = self.bf_mexists(key, &[item])?;
        Ok(results.first().copied().unwrap_or(false))
    }

    /// BF.MEXISTS key item [item ...] - Check multiple items
    pub fn bf_mexists(&self, key: &str, items: &[&[u8]]) -> Result<Vec<bool>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![false; items.len()]),
        };

        // Get filter data
        let (bits, size, num_hashes): (Vec<u8>, i64, i64) = conn.query_row(
            "SELECT bits, size, num_hashes FROM bloom_filters WHERE key_id = ?1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;

        let size = size as usize;
        let num_hashes = num_hashes as usize;

        let results: Vec<bool> = items
            .iter()
            .map(|item| {
                let indices = Self::bf_get_indices(item, size, num_hashes);
                indices.iter().all(|&idx| {
                    let byte_idx = idx / 8;
                    let bit_idx = idx % 8;
                    byte_idx < bits.len() && (bits[byte_idx] & (1 << bit_idx)) != 0
                })
            })
            .collect();

        Ok(results)
    }

    /// BF.CARD key - Get estimated number of items added
    pub fn bf_card(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let items_added: i64 = conn.query_row(
            "SELECT items_added FROM bloom_filters WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(items_added)
    }

    /// BF.INFO key - Get filter information
    pub fn bf_info(&self, key: &str) -> Result<Option<crate::types::BloomFilterInfo>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let (capacity, size, num_hashes, items_added, error_rate): (i64, i64, i64, i64, f64) = conn.query_row(
            "SELECT capacity, size, num_hashes, items_added, error_rate FROM bloom_filters WHERE key_id = ?1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        )?;

        Ok(Some(crate::types::BloomFilterInfo {
            capacity,
            size,
            num_hashes,
            items_added,
            error_rate,
        }))
    }

    // ========================================================================
    // Time Series Commands
    // ========================================================================

    /// Create TimeSeries key helper
    pub(crate) fn create_ts_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();
        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::TimeSeries as i32, now],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// Get or create TimeSeries key helper
    pub(crate) fn get_or_create_ts_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_ts_key(conn, key);
                    }
                }
                if key_type != KeyType::TimeSeries as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_ts_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Get TimeSeries key_id if it exists
    pub(crate) fn get_ts_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                if key_type != KeyType::TimeSeries as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}
