//! Probabilistic Data Structures
//!
//! This module implements HyperLogLog and Bloom Filter commands.
//! Bloom filter uses a scalable design matching RedisBloom semantics
//! (geometric FPR tightening, expansion factor, NONSCALING mode).

use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::KeyType;

// ========================================================================
// Scalable Bloom Filter (matches redkart + RedisBloom semantics)
// ========================================================================

/// Tightening ratio for scalable bloom filters (matches RedisBloom).
/// Each successive sub-filter uses a tighter FPR: error_rate * (1-r) * r^n
/// so the sum converges to the target error_rate.
const TIGHTENING_RATIO: f64 = 0.5;

/// A scalable Bloom filter that can grow as items are added.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BloomFilter {
    filters: Vec<BloomSubFilter>,
    error_rate: f64,
    initial_capacity: usize,
    expansion: u32,
    scaling: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BloomSubFilter {
    bits: Vec<u8>,
    num_bits: usize,
    num_hashes: u32,
    items_added: usize,
    capacity: usize,
}

/// Info about a bloom filter
#[derive(Debug, Clone)]
struct BloomInfo {
    capacity: usize,
    size: usize,
    num_filters: usize,
    num_items: usize,
    num_hashes: u32,
    expansion: u32,
}

impl BloomFilter {
    fn new(error_rate: f64, capacity: usize, expansion: u32, scaling: bool) -> Self {
        let sub_fpr = if scaling {
            Self::sub_filter_fpr(error_rate, 0)
        } else {
            error_rate
        };
        let sub = BloomSubFilter::new(sub_fpr, capacity);
        Self {
            filters: vec![sub],
            error_rate,
            initial_capacity: capacity,
            expansion,
            scaling,
        }
    }

    /// Compute FPR for sub-filter at index n.
    /// Uses geometric tightening so the sum converges to error_rate.
    fn sub_filter_fpr(error_rate: f64, n: usize) -> f64 {
        error_rate * (1.0 - TIGHTENING_RATIO) * TIGHTENING_RATIO.powi(n as i32)
    }

    fn with_defaults(error_rate: f64, capacity: usize) -> Self {
        Self::new(error_rate, capacity, 2, true)
    }

    /// Add an item to the filter.
    /// Returns `Some(true)` if the item is new, `Some(false)` if it already existed,
    /// or `None` if the non-scaling filter is full (matches Redis -2 error).
    fn add(&mut self, item: &[u8]) -> Option<bool> {
        if self.exists(item) {
            return Some(false);
        }

        let last_idx = self.filters.len() - 1;
        let last = &self.filters[last_idx];

        if last.items_added >= last.capacity {
            if self.scaling {
                let new_capacity = last.capacity * self.expansion as usize;
                let n = self.filters.len();
                let sub_fpr = Self::sub_filter_fpr(self.error_rate, n);
                let new_sub = BloomSubFilter::new(sub_fpr, new_capacity);
                self.filters.push(new_sub);
            } else {
                return None;
            }
        }

        let last_idx = self.filters.len() - 1;
        self.filters[last_idx].add(item);
        Some(true)
    }

    /// Check if an item might exist in the filter.
    fn exists(&self, item: &[u8]) -> bool {
        // Check newest sub-filter first (matches Redis check order)
        self.filters.iter().rev().any(|f| f.exists(item))
    }

    fn info(&self) -> BloomInfo {
        BloomInfo {
            capacity: self.filters.iter().map(|f| f.capacity).sum(),
            size: self.filters.iter().map(|f| f.bits.len()).sum(),
            num_filters: self.filters.len(),
            num_items: self.filters.iter().map(|f| f.items_added).sum(),
            num_hashes: self.filters.first().map(|f| f.num_hashes).unwrap_or(0),
            expansion: self.expansion,
        }
    }

    fn error_rate(&self) -> f64 {
        self.error_rate
    }

    fn to_bytes(&self) -> Vec<u8> {
        rmp_serde::to_vec(self).expect("bloom filter serialization failed")
    }

    fn from_bytes(bytes: &[u8]) -> std::result::Result<Self, rmp_serde::decode::Error> {
        rmp_serde::from_slice(bytes)
    }
}

impl BloomSubFilter {
    fn new(error_rate: f64, capacity: usize) -> Self {
        let ln2 = std::f64::consts::LN_2;
        let ln2_sq = ln2 * ln2;

        let num_bits = (-(capacity as f64) * error_rate.ln() / ln2_sq).ceil() as usize;
        let num_bits = num_bits.max(8);

        let num_hashes = ((num_bits as f64 / capacity as f64) * ln2).ceil() as u32;
        let num_hashes = num_hashes.max(1).min(16);

        let num_bytes = (num_bits + 7) / 8;

        Self {
            bits: vec![0u8; num_bytes],
            num_bits,
            num_hashes,
            items_added: 0,
            capacity,
        }
    }

    fn add(&mut self, item: &[u8]) {
        for i in 0..self.num_hashes {
            let bit_idx = self.hash(item, i);
            let byte_idx = bit_idx / 8;
            let bit_offset = bit_idx % 8;
            self.bits[byte_idx] |= 1 << bit_offset;
        }
        self.items_added += 1;
    }

    fn exists(&self, item: &[u8]) -> bool {
        for i in 0..self.num_hashes {
            let bit_idx = self.hash(item, i);
            let byte_idx = bit_idx / 8;
            let bit_offset = bit_idx % 8;
            if (self.bits[byte_idx] & (1 << bit_offset)) == 0 {
                return false;
            }
        }
        true
    }

    fn hash(&self, item: &[u8], seed: u32) -> usize {
        let mut hasher1 = DefaultHasher::new();
        item.hash(&mut hasher1);
        let h1 = hasher1.finish();

        let mut hasher2 = DefaultHasher::new();
        seed.hash(&mut hasher2);
        item.hash(&mut hasher2);
        let h2 = hasher2.finish();

        let combined = h1.wrapping_add((seed as u64).wrapping_mul(h2));
        (combined as usize) % self.num_bits
    }
}

impl Db {
    pub fn pfadd(&self, key: &str, elements: &[&[u8]]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<bool> {
            let key_id = self.get_or_create_hll_key(&conn, key)?;

            // Get existing registers, tracking whether hll row exists
            let (mut registers, hll_exists) = match conn.query_row(
                "SELECT registers FROM hll WHERE key_id = ?1",
                params![key_id],
                |row| row.get::<_, Vec<u8>>(0),
            ) {
                Ok(regs) => (regs, true),
                Err(_) => (vec![0u8; Self::HLL_M], false),
            };

            // Track if any register was updated
            let mut modified = false;

            for element in elements {
                let (index, count) = Self::hll_hash(element);
                if count > registers[index] {
                    registers[index] = count;
                    modified = true;
                }
            }

            // Write registers if modified OR if hll row doesn't exist yet
            // (ensures newly created keys always have a consistent hll row)
            if modified || !hll_exists {
                conn.execute(
                    "INSERT INTO hll (key_id, registers) VALUES (?1, ?2)
                     ON CONFLICT(key_id) DO UPDATE SET registers = excluded.registers",
                    params![key_id, registers],
                )?;
                if modified {
                    conn.execute(
                        "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                        params![now, key_id],
                    )?;
                }
            }

            Ok(modified)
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

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<()> {
            // Start from dest's existing registers (preserve dest data)
            let mut merged = if let Some(key_id) = self.get_hll_key_id(&conn, dest)? {
                conn.query_row(
                    "SELECT registers FROM hll WHERE key_id = ?1",
                    params![key_id],
                    |row| row.get(0),
                )
                .unwrap_or_else(|_| vec![0u8; Self::HLL_M])
            } else {
                vec![0u8; Self::HLL_M]
            };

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
        })();
        match result {
            Ok(()) => {
                conn.execute_batch("COMMIT")?;
                Ok(())
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    // ========================================================================
    // Bloom Filter Commands (Scalable Bloom Filter, matches RedisBloom)
    // ========================================================================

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

    /// Load bloom filter from DB
    fn bf_load(&self, conn: &Connection, key_id: i64) -> Result<BloomFilter> {
        let data: Vec<u8> = conn.query_row(
            "SELECT data FROM bloom_filters WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;
        BloomFilter::from_bytes(&data)
            .map_err(|e| KvError::Other(format!("invalid bloom filter: {}", e)))
    }

    /// Save bloom filter to DB
    fn bf_save(&self, conn: &Connection, key_id: i64, bf: &BloomFilter) -> Result<()> {
        let data = bf.to_bytes();
        conn.execute(
            "INSERT INTO bloom_filters (key_id, data) VALUES (?1, ?2)
             ON CONFLICT(key_id) DO UPDATE SET data = excluded.data",
            params![key_id, data],
        )?;
        Ok(())
    }

    /// BF.RESERVE key error_rate capacity [EXPANSION expansion] [NONSCALING]
    pub fn bf_reserve(
        &self,
        key: &str,
        error_rate: f64,
        capacity: i64,
        expansion: Option<u32>,
        nonscaling: bool,
    ) -> Result<()> {
        if error_rate <= 0.0 || error_rate >= 1.0 {
            return Err(KvError::InvalidArgument("error_rate must be between 0 and 1".into()));
        }
        if capacity <= 0 {
            return Err(KvError::InvalidArgument("capacity must be positive".into()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<()> {
            // Check if key exists (including expired keys)
            let existing: std::result::Result<(i64, Option<i64>), _> = conn.query_row(
                "SELECT id, expire_at FROM keys WHERE db = ?1 AND key = ?2",
                params![db, key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            );

            match existing {
                Ok((key_id, expire_at)) => {
                    let expired = expire_at.map_or(false, |exp| exp <= now);
                    if expired {
                        // Key is expired — delete it and proceed with reserve
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                    } else {
                        return Err(KvError::Other("key already exists".into()));
                    }
                }
                Err(rusqlite::Error::QueryReturnedNoRows) => {}
                Err(e) => return Err(e.into()),
            }

            let bf = BloomFilter::new(
                error_rate,
                capacity as usize,
                expansion.unwrap_or(2),
                !nonscaling,
            );

            let key_id = self.create_bf_key(&conn, key)?;
            self.bf_save(&conn, key_id, &bf)?;

            conn.execute(
                "UPDATE keys SET updated_at = ?1 WHERE id = ?2",
                params![now, key_id],
            )?;

            Ok(())
        })();
        match result {
            Ok(()) => {
                conn.execute_batch("COMMIT")?;
                Ok(())
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// BF.ADD key item - Add an item to the filter
    pub fn bf_add(&self, key: &str, item: &[u8]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<bool> {
            let key_id = match self.get_bf_key_id(&conn, key)? {
                Some(id) => id,
                None => {
                    // Auto-create with Redis defaults (1% error, 100 capacity)
                    let bf = BloomFilter::with_defaults(0.01, 100);
                    let key_id = self.create_bf_key(&conn, key)?;
                    self.bf_save(&conn, key_id, &bf)?;
                    key_id
                }
            };

            let mut bf = self.bf_load(&conn, key_id)?;
            let is_new = bf.add(item)
                .ok_or_else(|| KvError::Other("non-scaling filter is full".into()))?;

            // Only save when item was actually new (Fix 5: skip save on duplicate)
            if is_new {
                self.bf_save(&conn, key_id, &bf)?;
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;
            }

            Ok(is_new)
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

    /// BF.MADD key item [item ...] - Add multiple items
    /// Returns Option<bool> per item: Some(true)=new, Some(false)=existed, None=overflow error
    pub fn bf_madd(&self, key: &str, items: &[&[u8]]) -> Result<Vec<Option<bool>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<Vec<Option<bool>>> {
            let key_id = match self.get_bf_key_id(&conn, key)? {
                Some(id) => id,
                None => {
                    // Auto-create with Redis defaults (1% error, 100 capacity)
                    let bf = BloomFilter::with_defaults(0.01, items.len().max(100));
                    let key_id = self.create_bf_key(&conn, key)?;
                    self.bf_save(&conn, key_id, &bf)?;
                    key_id
                }
            };

            let mut bf = self.bf_load(&conn, key_id)?;
            let mut results = Vec::with_capacity(items.len());
            let mut any_added = false;
            for item in items {
                match bf.add(item) {
                    Some(is_new) => {
                        if is_new {
                            any_added = true;
                        }
                        results.push(Some(is_new));
                    }
                    None => results.push(None), // per-item overflow error
                }
            }

            if any_added {
                self.bf_save(&conn, key_id, &bf)?;
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;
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

    /// BF.EXISTS key item - Check if item possibly exists
    pub fn bf_exists(&self, key: &str, item: &[u8]) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let bf = self.bf_load(&conn, key_id)?;
        Ok(bf.exists(item))
    }

    /// BF.MEXISTS key item [item ...] - Check multiple items
    pub fn bf_mexists(&self, key: &str, items: &[&[u8]]) -> Result<Vec<bool>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![false; items.len()]),
        };

        let bf = self.bf_load(&conn, key_id)?;
        Ok(items.iter().map(|item| bf.exists(item)).collect())
    }

    /// BF.CARD key - Get estimated number of items added
    pub fn bf_card(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let bf = self.bf_load(&conn, key_id)?;
        Ok(bf.info().num_items as i64)
    }

    /// BF.INFO key - Get filter information
    pub fn bf_info(&self, key: &str) -> Result<Option<crate::types::BloomFilterInfo>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_bf_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let bf = self.bf_load(&conn, key_id)?;
        let info = bf.info();
        Ok(Some(crate::types::BloomFilterInfo {
            capacity: info.capacity as i64,
            size: info.size as i64,
            num_filters: info.num_filters as i64,
            num_hashes: info.num_hashes as i64,
            items_added: info.num_items as i64,
            error_rate: bf.error_rate(),
            expansion: info.expansion,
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
