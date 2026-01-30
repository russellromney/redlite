//! Time Series Operations
//!
//! This module implements Redis time series commands.

use rusqlite::params;

use super::Db;
use crate::error::{KvError, Result};

impl Db {
    pub fn ts_add(&self, key: &str, timestamp: i64, value: f64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let now = Self::now_ms();

        let ts = if timestamp == 0 { now } else { timestamp };
        let key_id = self.get_or_create_ts_key(&conn, key)?;

        // Insert data point (UPSERT for duplicate timestamps)
        conn.execute(
            "INSERT INTO timeseries (key_id, timestamp, value) VALUES (?1, ?2, ?3)
             ON CONFLICT(key_id, timestamp) DO UPDATE SET value = excluded.value",
            params![key_id, ts, value],
        )?;

        // Recompute metadata from actual data (avoids double-count on duplicate timestamps)
        conn.execute(
            "INSERT OR REPLACE INTO timeseries_meta (key_id, total_samples, first_timestamp, last_timestamp)
             SELECT ?1, COUNT(*), MIN(timestamp), MAX(timestamp) FROM timeseries WHERE key_id = ?1",
            params![key_id],
        )?;

        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(ts)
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

    /// TS.RANGE key from to - Get data points in range
    /// from=-1 or from=0 means minimum, to=-1 or to=i64::MAX means maximum
    pub fn ts_range(&self, key: &str, from: i64, to: i64) -> Result<Vec<(i64, f64)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_ts_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Handle -1 as "unbounded"
        let from_ts = if from == -1 { 0 } else { from };
        let to_ts = if to == -1 { i64::MAX } else { to };

        let mut stmt = conn.prepare(
            "SELECT timestamp, value FROM timeseries
             WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
             ORDER BY timestamp ASC"
        )?;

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
        let query = if agg_lower == "first" || agg_lower == "last" {
            let order = if agg_lower == "first" { "ASC" } else { "DESC" };
            format!(
                "WITH range_data AS (
                    SELECT timestamp, value,
                           (SELECT MIN(timestamp) FROM timeseries WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3) as first_ts
                    FROM timeseries
                    WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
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
            // Align buckets to the first timestamp in the range
            format!(
                "WITH range_data AS (
                    SELECT timestamp, value,
                           (SELECT MIN(timestamp) FROM timeseries WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3) as first_ts
                    FROM timeseries
                    WHERE key_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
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

        let result: std::result::Result<(i64, Option<i64>, Option<i64>), _> = conn.query_row(
            "SELECT total_samples, first_timestamp, last_timestamp FROM timeseries_meta WHERE key_id = ?1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((total_samples, first_timestamp, last_timestamp)) => {
                Ok(Some(crate::types::TSInfo {
                    total_samples,
                    first_timestamp,
                    last_timestamp,
                }))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                // Key exists but no metadata yet
                Ok(Some(crate::types::TSInfo {
                    total_samples: 0,
                    first_timestamp: None,
                    last_timestamp: None,
                }))
            }
            Err(e) => Err(e.into()),
        }
    }
}
