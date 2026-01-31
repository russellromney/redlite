//! Time Series Operations
//!
//! This module implements Redis time series commands.

use rusqlite::params;

use super::Db;
use crate::error::{KvError, Result};
use crate::types::DuplicatePolicy;

impl Db {
    pub fn ts_add(&self, key: &str, timestamp: i64, value: f64) -> Result<i64> {
        if !value.is_finite() {
            return Err(KvError::InvalidArgument("value must be finite (not NaN or Inf)".into()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let ts = if timestamp == 0 { now } else { timestamp };
        let key_id = self.get_or_create_ts_key(&conn, key)?;

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            // Look up duplicate policy (default LAST if no meta row yet)
            let duplicate_policy: DuplicatePolicy = conn.query_row(
                "SELECT duplicate_policy FROM timeseries_meta WHERE key_id = ?1",
                params![key_id],
                |row| {
                    let s: String = row.get(0)?;
                    Ok(DuplicatePolicy::from_str(&s).unwrap_or(DuplicatePolicy::Last))
                },
            ).unwrap_or(DuplicatePolicy::Last);

            // Check if timestamp already exists and get current value
            let existing_value: Option<f64> = conn.query_row(
                "SELECT value FROM timeseries WHERE key_id = ?1 AND timestamp = ?2",
                params![key_id, ts],
                |row| row.get(0),
            ).ok();

            if let Some(old_value) = existing_value {
                // Duplicate timestamp - apply policy
                match duplicate_policy {
                    DuplicatePolicy::Block => {
                        return Err(KvError::Other("ERR TSDB: duplicate sample".into()));
                    }
                    DuplicatePolicy::First => {
                        // Keep the first value, no update needed
                    }
                    DuplicatePolicy::Last => {
                        conn.execute(
                            "UPDATE timeseries SET value = ?1 WHERE key_id = ?2 AND timestamp = ?3",
                            params![value, key_id, ts],
                        )?;
                    }
                    DuplicatePolicy::Min => {
                        let min_val = old_value.min(value);
                        conn.execute(
                            "UPDATE timeseries SET value = ?1 WHERE key_id = ?2 AND timestamp = ?3",
                            params![min_val, key_id, ts],
                        )?;
                    }
                    DuplicatePolicy::Max => {
                        let max_val = old_value.max(value);
                        conn.execute(
                            "UPDATE timeseries SET value = ?1 WHERE key_id = ?2 AND timestamp = ?3",
                            params![max_val, key_id, ts],
                        )?;
                    }
                    DuplicatePolicy::Sum => {
                        let sum_val = old_value + value;
                        if !sum_val.is_finite() {
                            return Err(KvError::InvalidArgument("result value is not finite".into()));
                        }
                        conn.execute(
                            "UPDATE timeseries SET value = ?1 WHERE key_id = ?2 AND timestamp = ?3",
                            params![sum_val, key_id, ts],
                        )?;
                    }
                }
            } else {
                // New timestamp - insert
                conn.execute(
                    "INSERT INTO timeseries (key_id, timestamp, value) VALUES (?1, ?2, ?3)",
                    params![key_id, ts, value],
                )?;

                // Incremental metadata update (only for new samples)
                conn.execute(
                    "INSERT INTO timeseries_meta (key_id, total_samples, first_timestamp, last_timestamp)
                     VALUES (?1, 1, ?2, ?2)
                     ON CONFLICT(key_id) DO UPDATE SET
                         total_samples = total_samples + 1,
                         first_timestamp = MIN(COALESCE(first_timestamp, ?2), ?2),
                         last_timestamp = MAX(COALESCE(last_timestamp, ?2), ?2)",
                    params![key_id, ts],
                )?;
            }

            // Enforce retention policy
            let retention: i64 = conn.query_row(
                "SELECT retention FROM timeseries_meta WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            ).unwrap_or(0);

            if retention > 0 {
                let cutoff = now - retention;
                let deleted = conn.execute(
                    "DELETE FROM timeseries WHERE key_id = ?1 AND timestamp < ?2",
                    params![key_id, cutoff],
                )?;
                if deleted > 0 {
                    // Recompute metadata after retention pruning
                    conn.execute(
                        "UPDATE timeseries_meta SET
                            total_samples = (SELECT COUNT(*) FROM timeseries WHERE key_id = ?1),
                            first_timestamp = (SELECT MIN(timestamp) FROM timeseries WHERE key_id = ?1),
                            last_timestamp = (SELECT MAX(timestamp) FROM timeseries WHERE key_id = ?1)
                         WHERE key_id = ?1",
                        params![key_id],
                    )?;
                }
            }

            // Execute compaction rules
            self.ts_execute_compaction(&conn, key_id, ts)?;

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            Ok(ts)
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

    /// TS.GET key - Get the latest data point
    pub fn ts_get(&self, key: &str) -> Result<Option<(i64, f64)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let result: std::result::Result<(i64, f64), _> = conn.query_row(
            "SELECT timestamp, value FROM timeseries WHERE key_id = ?1 ORDER BY timestamp DESC LIMIT 1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        );

        match result {
            Ok((ts, val)) => Ok(Some((ts, val))),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// TS.RANGE key from to [COUNT count] - Get data points in range
    /// from=-1 or from=0 means minimum, to=-1 or to=i64::MAX means maximum
    pub fn ts_range(&self, key: &str, from: i64, to: i64, count: Option<usize>) -> Result<Vec<(i64, f64)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Handle -1 as "unbounded"
        let from_ts = if from == -1 { 0 } else { from };
        let to_ts = if to == -1 { i64::MAX } else { to };

        let query = match count {
            Some(limit) => format!(
                "SELECT timestamp, value FROM timeseries
                 WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                 ORDER BY timestamp ASC
                 LIMIT {}", limit
            ),
            None => "SELECT timestamp, value FROM timeseries
                 WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                 ORDER BY timestamp ASC".to_string(),
        };

        let mut stmt = conn.prepare(&query)?;
        let results: Vec<(i64, f64)> = stmt
            .query_map(params![key_id, from_ts, to_ts], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(results)
    }

    /// TS.RANGE with aggregation
    /// agg: "avg", "sum", "min", "max", "count", "first", "last"
    /// bucket: aggregation bucket size in milliseconds
    /// from=-1 means minimum, to=-1 means maximum
    pub fn ts_range_agg(
        &self,
        key: &str,
        from: i64,
        to: i64,
        agg: &str,
        bucket: i64,
    ) -> Result<Vec<(i64, f64)>> {
        if bucket <= 0 {
            return Err(KvError::InvalidArgument("bucket must be positive".into()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Handle -1 as "unbounded"
        let from_ts = if from == -1 { 0 } else { from };
        let to_ts = if to == -1 { i64::MAX } else { to };

        let agg_lower = agg.to_lowercase();

        // For first/last, use ROW_NUMBER windowing; for others, use aggregate functions
        // All use the same bucket alignment: first_ts + ((ts - first_ts) / bucket) * bucket
        // first_ts is computed once via a separate CTE to avoid O(n²) correlated subquery
        let query = if agg_lower == "first" || agg_lower == "last" {
            let order = if agg_lower == "first" { "ASC" } else { "DESC" };
            format!(
                "WITH bounds AS (
                    SELECT MIN(timestamp) as first_ts
                    FROM timeseries WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                ),
                range_data AS (
                    SELECT t.timestamp, t.value, b.first_ts
                    FROM timeseries t, bounds b
                    WHERE t.key_id = ?1 AND t.timestamp >= ?2 AND t.timestamp <= ?3
                )
                SELECT bucket_ts, value FROM (
                    SELECT first_ts + (((timestamp - first_ts) / ?4) * ?4) as bucket_ts, value,
                           ROW_NUMBER() OVER (PARTITION BY (first_ts + (((timestamp - first_ts) / ?4) * ?4)) ORDER BY timestamp {}) as rn
                    FROM range_data
                )
                WHERE rn = 1
                ORDER BY bucket_ts ASC",
                order
            )
        } else {
            let agg_func = match agg_lower.as_str() {
                "avg" => "AVG(value)",
                "sum" => "SUM(value)",
                "min" => "MIN(value)",
                "max" => "MAX(value)",
                "count" => "COUNT(*)",
                _ => return Err(KvError::InvalidArgument(format!("unknown aggregation: {}", agg))),
            };
            format!(
                "WITH bounds AS (
                    SELECT MIN(timestamp) as first_ts
                    FROM timeseries WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                ),
                range_data AS (
                    SELECT t.timestamp, t.value, b.first_ts
                    FROM timeseries t, bounds b
                    WHERE t.key_id = ?1 AND t.timestamp >= ?2 AND t.timestamp <= ?3
                )
                SELECT first_ts + (((timestamp - first_ts) / ?4) * ?4) as bucket_ts, {}
                FROM range_data
                GROUP BY bucket_ts
                ORDER BY bucket_ts ASC",
                agg_func
            )
        };

        let mut stmt = conn.prepare(&query)?;
        let results: Vec<(i64, f64)> = stmt
            .query_map(params![key_id, from_ts, to_ts, bucket], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(results)
    }

    /// TS.INFO key - Get time series information
    pub fn ts_info(&self, key: &str) -> Result<Option<crate::types::TSInfo>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let result: std::result::Result<(i64, Option<i64>, Option<i64>, i64, String, i64), _> = conn.query_row(
            "SELECT total_samples, first_timestamp, last_timestamp, retention, duplicate_policy, chunk_size
             FROM timeseries_meta WHERE key_id = ?1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
        );

        let (total_samples, first_timestamp, last_timestamp, retention, dup_policy_str, chunk_size) = match result {
            Ok(row) => row,
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                // Key exists but no metadata yet
                return Ok(Some(crate::types::TSInfo {
                    total_samples: 0,
                    first_timestamp: None,
                    last_timestamp: None,
                    retention: 0,
                    duplicate_policy: DuplicatePolicy::Last,
                    chunk_size: 4096,
                    labels: vec![],
                    rules: vec![],
                }));
            }
            Err(e) => return Err(e.into()),
        };

        let duplicate_policy = DuplicatePolicy::from_str(&dup_policy_str).unwrap_or(DuplicatePolicy::Last);

        // Fetch labels
        let mut label_stmt = conn.prepare(
            "SELECT label, value FROM timeseries_labels WHERE key_id = ?1 ORDER BY label"
        )?;
        let labels: Vec<(String, String)> = label_stmt
            .query_map(params![key_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        // Fetch compaction rules
        let mut rule_stmt = conn.prepare(
            "SELECT k.key, r.aggregation, r.bucket_duration, r.alignment
             FROM timeseries_rules r
             JOIN keys k ON k.id = r.dest_key_id
             WHERE r.source_key_id = ?1"
        )?;
        let rules: Vec<crate::types::TSRule> = rule_stmt
            .query_map(params![key_id], |row| {
                Ok(crate::types::TSRule {
                    dest_key: row.get(0)?,
                    aggregation: row.get(1)?,
                    bucket_duration: row.get(2)?,
                    alignment: row.get(3)?,
                })
            })?
            .filter_map(|r| r.ok())
            .collect();

        Ok(Some(crate::types::TSInfo {
            total_samples,
            first_timestamp,
            last_timestamp,
            retention,
            duplicate_policy,
            chunk_size,
            labels,
            rules,
        }))
    }

    /// TS.CREATE key [RETENTION retentionTime] [ENCODING encoding] [CHUNK_SIZE size] [DUPLICATE_POLICY policy] [LABELS label value ...]
    pub fn ts_create(
        &self,
        key: &str,
        retention: i64,
        duplicate_policy: DuplicatePolicy,
        chunk_size: i64,
        labels: &[(String, String)],
    ) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<()> {
            // Check if key already exists (inside transaction to prevent race)
            let existing: std::result::Result<i64, _> = conn.query_row(
                "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
                params![db, key],
                |row| row.get(0),
            );
            if existing.is_ok() {
                return Err(KvError::Other("ERR TSDB: key already exists".into()));
            }

            let key_id = self.create_ts_key(&conn, key)?;

            conn.execute(
                "INSERT INTO timeseries_meta (key_id, total_samples, first_timestamp, last_timestamp, retention, duplicate_policy, chunk_size)
                 VALUES (?1, 0, NULL, NULL, ?2, ?3, ?4)",
                params![key_id, retention, duplicate_policy.as_str(), chunk_size],
            )?;

            for (label, value) in labels {
                conn.execute(
                    "INSERT INTO timeseries_labels (key_id, label, value) VALUES (?1, ?2, ?3)",
                    params![key_id, label, value],
                )?;
            }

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

    /// TS.ALTER key [RETENTION retentionTime] [CHUNK_SIZE size] [DUPLICATE_POLICY policy] [LABELS label value ...]
    pub fn ts_alter(
        &self,
        key: &str,
        retention: Option<i64>,
        duplicate_policy: Option<DuplicatePolicy>,
        chunk_size: Option<i64>,
        labels: Option<&[(String, String)]>,
    ) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::Other("ERR TSDB: the key does not exist".into())),
        };

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<()> {
            // Ensure meta row exists
            conn.execute(
                "INSERT OR IGNORE INTO timeseries_meta (key_id, total_samples) VALUES (?1, 0)",
                params![key_id],
            )?;

            if let Some(ret) = retention {
                conn.execute(
                    "UPDATE timeseries_meta SET retention = ?1 WHERE key_id = ?2",
                    params![ret, key_id],
                )?;
            }
            if let Some(dp) = duplicate_policy {
                conn.execute(
                    "UPDATE timeseries_meta SET duplicate_policy = ?1 WHERE key_id = ?2",
                    params![dp.as_str(), key_id],
                )?;
            }
            if let Some(cs) = chunk_size {
                conn.execute(
                    "UPDATE timeseries_meta SET chunk_size = ?1 WHERE key_id = ?2",
                    params![cs, key_id],
                )?;
            }
            if let Some(new_labels) = labels {
                // Replace all labels
                conn.execute(
                    "DELETE FROM timeseries_labels WHERE key_id = ?1",
                    params![key_id],
                )?;
                for (label, value) in new_labels {
                    conn.execute(
                        "INSERT INTO timeseries_labels (key_id, label, value) VALUES (?1, ?2, ?3)",
                        params![key_id, label, value],
                    )?;
                }
            }

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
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

    /// TS.DEL key fromTimestamp toTimestamp
    pub fn ts_del(&self, key: &str, from: i64, to: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Err(KvError::Other("ERR TSDB: the key does not exist".into())),
        };

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            let deleted = conn.execute(
                "DELETE FROM timeseries WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3",
                params![key_id, from, to],
            )?;

            // Recompute metadata after deletion
            conn.execute(
                "UPDATE timeseries_meta SET
                    total_samples = (SELECT COUNT(*) FROM timeseries WHERE key_id = ?1),
                    first_timestamp = (SELECT MIN(timestamp) FROM timeseries WHERE key_id = ?1),
                    last_timestamp = (SELECT MAX(timestamp) FROM timeseries WHERE key_id = ?1)
                 WHERE key_id = ?1",
                params![key_id],
            )?;

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            Ok(deleted as i64)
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

    /// TS.REVRANGE key from to [COUNT count] - Get data points in range, reverse order
    pub fn ts_revrange(&self, key: &str, from: i64, to: i64, count: Option<usize>) -> Result<Vec<(i64, f64)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let from_ts = if from == -1 { 0 } else { from };
        let to_ts = if to == -1 { i64::MAX } else { to };

        let query = match count {
            Some(limit) => format!(
                "SELECT timestamp, value FROM timeseries
                 WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                 ORDER BY timestamp DESC
                 LIMIT {}", limit
            ),
            None => "SELECT timestamp, value FROM timeseries
                 WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                 ORDER BY timestamp DESC".to_string(),
        };

        let mut stmt = conn.prepare(&query)?;
        let results: Vec<(i64, f64)> = stmt
            .query_map(params![key_id, from_ts, to_ts], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(results)
    }

    /// TS.REVRANGE with aggregation - same as ts_range_agg but results in DESC order
    pub fn ts_revrange_agg(
        &self,
        key: &str,
        from: i64,
        to: i64,
        agg: &str,
        bucket: i64,
    ) -> Result<Vec<(i64, f64)>> {
        let mut results = self.ts_range_agg(key, from, to, agg, bucket)?;
        results.reverse();
        Ok(results)
    }

    /// TS.MADD key timestamp value [key timestamp value ...]
    pub fn ts_madd(&self, entries: &[(&str, i64, f64)]) -> Result<Vec<std::result::Result<i64, KvError>>> {
        let mut results = Vec::with_capacity(entries.len());
        for (key, timestamp, value) in entries {
            results.push(self.ts_add(key, *timestamp, *value));
        }
        Ok(results)
    }

    /// TS.INCRBY key addend [TIMESTAMP timestamp]
    pub fn ts_incrby(&self, key: &str, addend: f64, timestamp: i64) -> Result<i64> {
        if !addend.is_finite() {
            return Err(KvError::InvalidArgument("value must be finite (not NaN or Inf)".into()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();
        let ts = if timestamp == 0 { now } else { timestamp };
        let key_id = self.get_or_create_ts_key(&conn, key)?;

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            // Get current value at this timestamp, or latest value, or 0
            let current: f64 = conn.query_row(
                "SELECT COALESCE(
                    (SELECT value FROM timeseries WHERE key_id = ?1 AND timestamp = ?2),
                    (SELECT value FROM timeseries WHERE key_id = ?1 ORDER BY timestamp DESC LIMIT 1),
                    0.0
                )",
                params![key_id, ts],
                |row| row.get(0),
            )?;

            let new_value = current + addend;
            if !new_value.is_finite() {
                return Err(KvError::InvalidArgument("result value is not finite".into()));
            }

            let exists: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM timeseries WHERE key_id = ?1 AND timestamp = ?2)",
                params![key_id, ts],
                |row| row.get(0),
            )?;

            conn.execute(
                "INSERT INTO timeseries (key_id, timestamp, value) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key_id, timestamp) DO UPDATE SET value = ?3",
                params![key_id, ts, new_value],
            )?;

            if !exists {
                conn.execute(
                    "INSERT INTO timeseries_meta (key_id, total_samples, first_timestamp, last_timestamp)
                     VALUES (?1, 1, ?2, ?2)
                     ON CONFLICT(key_id) DO UPDATE SET
                         total_samples = total_samples + 1,
                         first_timestamp = MIN(COALESCE(first_timestamp, ?2), ?2),
                         last_timestamp = MAX(COALESCE(last_timestamp, ?2), ?2)",
                    params![key_id, ts],
                )?;
            }

            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;

            Ok(ts)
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

    /// TS.DECRBY key subtrahend [TIMESTAMP timestamp]
    pub fn ts_decrby(&self, key: &str, subtrahend: f64, timestamp: i64) -> Result<i64> {
        self.ts_incrby(key, -subtrahend, timestamp)
    }

    /// TS.MGET FILTER filter...
    /// Returns Vec of (key_name, labels, timestamp, value)
    pub fn ts_mget(&self, filters: &[(&str, &str)]) -> Result<Vec<(String, Vec<(String, String)>, Option<(i64, f64)>)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;

        // Find all TS keys matching the label filters
        let key_ids = self.ts_filter_keys(&conn, db, filters)?;

        let mut results = Vec::new();
        for (key_id, key_name) in &key_ids {
            // Get labels
            let mut label_stmt = conn.prepare(
                "SELECT label, value FROM timeseries_labels WHERE key_id = ?1 ORDER BY label"
            )?;
            let labels: Vec<(String, String)> = label_stmt
                .query_map(params![key_id], |row| Ok((row.get(0)?, row.get(1)?)))?
                .filter_map(|r| r.ok())
                .collect();

            // Get latest point
            let latest: Option<(i64, f64)> = conn.query_row(
                "SELECT timestamp, value FROM timeseries WHERE key_id = ?1 ORDER BY timestamp DESC LIMIT 1",
                params![key_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).ok();

            results.push((key_name.clone(), labels, latest));
        }

        Ok(results)
    }

    /// TS.MRANGE fromTimestamp toTimestamp FILTER filter...
    /// Returns Vec of (key_name, labels, samples)
    pub fn ts_mrange(
        &self,
        from: i64,
        to: i64,
        agg: Option<(&str, i64)>,
        filters: &[(&str, &str)],
    ) -> Result<Vec<(String, Vec<(String, String)>, Vec<(i64, f64)>)>> {
        self.ts_mrange_impl(from, to, agg, filters, false)
    }

    /// TS.MREVRANGE fromTimestamp toTimestamp FILTER filter...
    pub fn ts_mrevrange(
        &self,
        from: i64,
        to: i64,
        agg: Option<(&str, i64)>,
        filters: &[(&str, &str)],
    ) -> Result<Vec<(String, Vec<(String, String)>, Vec<(i64, f64)>)>> {
        self.ts_mrange_impl(from, to, agg, filters, true)
    }

    fn ts_mrange_impl(
        &self,
        from: i64,
        to: i64,
        agg: Option<(&str, i64)>,
        filters: &[(&str, &str)],
        reverse: bool,
    ) -> Result<Vec<(String, Vec<(String, String)>, Vec<(i64, f64)>)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;

        let key_ids = self.ts_filter_keys(&conn, db, filters)?;

        // We need to drop the conn before calling ts_range/ts_range_agg since they acquire their own lock.
        // Instead, inline the queries here.
        let from_ts = if from == -1 { 0 } else { from };
        let to_ts = if to == -1 { i64::MAX } else { to };

        let mut results = Vec::new();
        for (key_id, key_name) in &key_ids {
            // Get labels
            let mut label_stmt = conn.prepare(
                "SELECT label, value FROM timeseries_labels WHERE key_id = ?1 ORDER BY label"
            )?;
            let labels: Vec<(String, String)> = label_stmt
                .query_map(params![key_id], |row| Ok((row.get(0)?, row.get(1)?)))?
                .filter_map(|r| r.ok())
                .collect();

            // Get samples
            let samples = if let Some((agg_type, bucket)) = agg {
                // Use aggregation - inline from ts_range_agg logic but use key_id directly
                self.ts_range_agg_by_id(&conn, *key_id, from_ts, to_ts, agg_type, bucket, reverse)?
            } else {
                let order = if reverse { "DESC" } else { "ASC" };
                let query = format!(
                    "SELECT timestamp, value FROM timeseries
                     WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                     ORDER BY timestamp {}",
                    order
                );
                let mut stmt = conn.prepare(&query)?;
                let rows: Vec<(i64, f64)> = stmt.query_map(params![key_id, from_ts, to_ts], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .filter_map(|r| r.ok())
                    .collect();
                rows
            };

            results.push((key_name.clone(), labels, samples));
        }

        Ok(results)
    }

    /// TS.QUERYINDEX filter...
    pub fn ts_queryindex(&self, filters: &[(&str, &str)]) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let db = self.selected_db;

        let key_ids = self.ts_filter_keys(&conn, db, filters)?;
        Ok(key_ids.into_iter().map(|(_, name)| name).collect())
    }

    /// TS.CREATERULE sourceKey destKey AGGREGATION aggregationType bucketDuration [alignTimestamp]
    pub fn ts_createrule(
        &self,
        source_key: &str,
        dest_key: &str,
        aggregation: &str,
        bucket_duration: i64,
        alignment: i64,
    ) -> Result<()> {
        if bucket_duration <= 0 {
            return Err(KvError::InvalidArgument("bucket duration must be positive".into()));
        }
        // Validate aggregation type
        let agg_lower = aggregation.to_lowercase();
        match agg_lower.as_str() {
            "avg" | "sum" | "min" | "max" | "count" | "first" | "last" => {}
            _ => return Err(KvError::InvalidArgument(format!("unknown aggregation: {}", aggregation))),
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let source_id = match self.get_ts_key_id(&conn, source_key)? {
            Some(id) => id,
            None => return Err(KvError::Other("ERR TSDB: the key does not exist".into())),
        };
        let dest_id = match self.get_ts_key_id(&conn, dest_key)? {
            Some(id) => id,
            None => return Err(KvError::Other("ERR TSDB: the key does not exist".into())),
        };

        if source_id == dest_id {
            return Err(KvError::Other("ERR TSDB: source and destination cannot be the same".into()));
        }

        conn.execute(
            "INSERT INTO timeseries_rules (source_key_id, dest_key_id, aggregation, bucket_duration, alignment)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![source_id, dest_id, agg_lower, bucket_duration, alignment],
        ).map_err(|e| {
            if let rusqlite::Error::SqliteFailure(ref err, _) = e {
                if err.code == rusqlite::ErrorCode::ConstraintViolation {
                    return KvError::Other("ERR TSDB: compaction rule already exists".into());
                }
            }
            e.into()
        })?;

        Ok(())
    }

    /// TS.DELETERULE sourceKey destKey
    pub fn ts_deleterule(&self, source_key: &str, dest_key: &str) -> Result<()> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let source_id = match self.get_ts_key_id(&conn, source_key)? {
            Some(id) => id,
            None => return Err(KvError::Other("ERR TSDB: the key does not exist".into())),
        };
        let dest_id = match self.get_ts_key_id(&conn, dest_key)? {
            Some(id) => id,
            None => return Err(KvError::Other("ERR TSDB: the key does not exist".into())),
        };

        let deleted = conn.execute(
            "DELETE FROM timeseries_rules WHERE source_key_id = ?1 AND dest_key_id = ?2",
            params![source_id, dest_id],
        )?;

        if deleted == 0 {
            return Err(KvError::Other("ERR TSDB: compaction rule does not exist".into()));
        }

        Ok(())
    }

    /// Filter time series keys by label predicates.
    /// Each filter is (label, value) -- key must have ALL labels with matching values.
    /// A value of "" means "label must exist (any value)".
    /// A value starting with "!" means "label must NOT equal this value" (strip the !).
    fn ts_filter_keys(
        &self,
        conn: &rusqlite::Connection,
        db: i32,
        filters: &[(&str, &str)],
    ) -> Result<Vec<(i64, String)>> {
        if filters.is_empty() {
            return Err(KvError::InvalidArgument("FILTER requires at least one filter".into()));
        }

        // Start with all TS keys
        let mut stmt = conn.prepare(
            "SELECT id, key FROM keys WHERE db = ?1 AND type = ?2 AND (expire_at IS NULL OR expire_at > ?3)"
        )?;
        let now = Self::now_ms();
        let all_keys: Vec<(i64, String)> = stmt
            .query_map(params![db, crate::types::KeyType::TimeSeries as i32, now], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        // Apply each filter
        let mut matched = all_keys;
        for (label, value) in filters {
            let label = *label;
            let value = *value;

            if value.starts_with('!') {
                // Negative filter: label != value (strip the !)
                let neg_val = &value[1..];
                matched.retain(|&(key_id, _)| {
                    let result: std::result::Result<String, _> = conn.query_row(
                        "SELECT value FROM timeseries_labels WHERE key_id = ?1 AND label = ?2",
                        params![key_id, label],
                        |row| row.get(0),
                    );
                    match result {
                        Ok(v) => v != neg_val,
                        Err(_) => true, // label doesn't exist, so it doesn't equal neg_val
                    }
                });
            } else if value.is_empty() {
                // Existence filter: label must exist
                matched.retain(|&(key_id, _)| {
                    let count: i64 = conn.query_row(
                        "SELECT COUNT(*) FROM timeseries_labels WHERE key_id = ?1 AND label = ?2",
                        params![key_id, label],
                        |row| row.get(0),
                    ).unwrap_or(0);
                    count > 0
                });
            } else {
                // Equality filter: label = value
                matched.retain(|&(key_id, _)| {
                    let result: std::result::Result<String, _> = conn.query_row(
                        "SELECT value FROM timeseries_labels WHERE key_id = ?1 AND label = ?2",
                        params![key_id, label],
                        |row| row.get(0),
                    );
                    matches!(result, Ok(v) if v == value)
                });
            }
        }

        Ok(matched)
    }

    /// Aggregated range query by key_id (used by mrange/mrevrange to avoid double-locking)
    fn ts_range_agg_by_id(
        &self,
        conn: &rusqlite::Connection,
        key_id: i64,
        from_ts: i64,
        to_ts: i64,
        agg: &str,
        bucket: i64,
        reverse: bool,
    ) -> Result<Vec<(i64, f64)>> {
        if bucket <= 0 {
            return Err(KvError::InvalidArgument("bucket must be positive".into()));
        }

        let agg_lower = agg.to_lowercase();
        let final_order = if reverse { "DESC" } else { "ASC" };

        let query = if agg_lower == "first" || agg_lower == "last" {
            let order = if agg_lower == "first" { "ASC" } else { "DESC" };
            format!(
                "WITH bounds AS (
                    SELECT MIN(timestamp) as first_ts
                    FROM timeseries WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                ),
                range_data AS (
                    SELECT t.timestamp, t.value, b.first_ts
                    FROM timeseries t, bounds b
                    WHERE t.key_id = ?1 AND t.timestamp >= ?2 AND t.timestamp <= ?3
                )
                SELECT bucket_ts, value FROM (
                    SELECT first_ts + (((timestamp - first_ts) / ?4) * ?4) as bucket_ts, value,
                           ROW_NUMBER() OVER (PARTITION BY (first_ts + (((timestamp - first_ts) / ?4) * ?4)) ORDER BY timestamp {}) as rn
                    FROM range_data
                )
                WHERE rn = 1
                ORDER BY bucket_ts {}",
                order, final_order
            )
        } else {
            let agg_func = match agg_lower.as_str() {
                "avg" => "AVG(value)",
                "sum" => "SUM(value)",
                "min" => "MIN(value)",
                "max" => "MAX(value)",
                "count" => "COUNT(*)",
                _ => return Err(KvError::InvalidArgument(format!("unknown aggregation: {}", agg))),
            };
            format!(
                "WITH bounds AS (
                    SELECT MIN(timestamp) as first_ts
                    FROM timeseries WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                ),
                range_data AS (
                    SELECT t.timestamp, t.value, b.first_ts
                    FROM timeseries t, bounds b
                    WHERE t.key_id = ?1 AND t.timestamp >= ?2 AND t.timestamp <= ?3
                )
                SELECT first_ts + (((timestamp - first_ts) / ?4) * ?4) as bucket_ts, {}
                FROM range_data
                GROUP BY bucket_ts
                ORDER BY bucket_ts {}",
                agg_func, final_order
            )
        };

        let mut stmt = conn.prepare(&query)?;
        let results: Vec<(i64, f64)> = stmt
            .query_map(params![key_id, from_ts, to_ts, bucket], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(results)
    }

    /// Execute compaction rules after inserting a sample into a source key.
    /// For each rule, computes the aggregation for the bucket containing `timestamp`
    /// and upserts the result into the destination key.
    fn ts_execute_compaction(
        &self,
        conn: &rusqlite::Connection,
        source_key_id: i64,
        timestamp: i64,
    ) -> Result<()> {
        let mut stmt = conn.prepare(
            "SELECT dest_key_id, aggregation, bucket_duration, alignment
             FROM timeseries_rules WHERE source_key_id = ?1"
        )?;
        let rules: Vec<(i64, String, i64, i64)> = stmt
            .query_map(params![source_key_id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        for (dest_key_id, aggregation, bucket_duration, alignment) in rules {
            // Calculate bucket boundaries
            let bucket_start = alignment + ((timestamp - alignment) / bucket_duration) * bucket_duration;
            let bucket_end = bucket_start + bucket_duration;

            // Compute aggregation for this bucket from source samples
            let agg_lower = aggregation.to_lowercase();
            let agg_value: Option<f64> = if agg_lower == "first" || agg_lower == "last" {
                let order = if agg_lower == "first" { "ASC" } else { "DESC" };
                let query = format!(
                    "SELECT value FROM timeseries
                     WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp < ?3
                     ORDER BY timestamp {} LIMIT 1",
                    order
                );
                conn.query_row(
                    &query,
                    params![source_key_id, bucket_start, bucket_end],
                    |row| row.get(0),
                ).ok()
            } else {
                let agg_func = match agg_lower.as_str() {
                    "avg" => "AVG(value)",
                    "sum" => "SUM(value)",
                    "min" => "MIN(value)",
                    "max" => "MAX(value)",
                    "count" => "CAST(COUNT(*) AS REAL)",
                    _ => continue,
                };
                let query = format!(
                    "SELECT {} FROM timeseries
                     WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp < ?3",
                    agg_func
                );
                conn.query_row(
                    &query,
                    params![source_key_id, bucket_start, bucket_end],
                    |row| row.get(0),
                ).ok()
            };

            if let Some(value) = agg_value {
                // Upsert aggregated value into destination
                conn.execute(
                    "INSERT INTO timeseries (key_id, timestamp, value) VALUES (?1, ?2, ?3)
                     ON CONFLICT(key_id, timestamp) DO UPDATE SET value = excluded.value",
                    params![dest_key_id, bucket_start, value],
                )?;

                // Update destination metadata
                conn.execute(
                    "INSERT INTO timeseries_meta (key_id, total_samples, first_timestamp, last_timestamp)
                     VALUES (?1, 1, ?2, ?2)
                     ON CONFLICT(key_id) DO UPDATE SET
                         total_samples = (SELECT COUNT(*) FROM timeseries WHERE key_id = ?1),
                         first_timestamp = (SELECT MIN(timestamp) FROM timeseries WHERE key_id = ?1),
                         last_timestamp = (SELECT MAX(timestamp) FROM timeseries WHERE key_id = ?1)",
                    params![dest_key_id, bucket_start],
                )?;
            }
        }

        Ok(())
    }
}
