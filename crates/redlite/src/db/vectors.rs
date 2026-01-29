//! Vector Operations
//!
//! This module implements Redis-compatible vector set commands.

use rusqlite::{params, Connection, OptionalExtension};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::KeyType;
#[cfg(feature = "vectors")]
use crate::types::{VectorInput, VectorQuantization, VectorSetInfo, VectorSimResult};

impl Db {
    #[cfg(feature = "vectors")]
    fn embedding_to_bytes(embedding: &[f32]) -> Vec<u8> {
        embedding.iter().flat_map(|f| f.to_le_bytes()).collect()
    }

    /// Helper: Convert bytes to f32 vector
    #[cfg(feature = "vectors")]
    fn bytes_to_embedding(bytes: &[u8]) -> Vec<f32> {
        bytes
            .chunks_exact(4)
            .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
            .collect()
    }

    /// VADD - Add element with vector to a vector set
    /// VADD key (FP32 blob | VALUES n v1 v2...) element [SETATTR json]
    #[cfg(feature = "vectors")]
    pub fn vadd(
        &self,
        key: &str,
        embedding: &[f32],
        element: &str,
        attributes: Option<&str>,
        quantization: VectorQuantization,
    ) -> Result<bool> {
        if embedding.is_empty() {
            return Err(KvError::Other("embedding cannot be empty".to_string()));
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_vector_key(&conn, key)?;

        // Check dimensions consistency (first element sets dimensions for the set)
        if let Some(expected_dims) = self.get_vector_set_dimensions(&conn, key_id)? {
            if embedding.len() != expected_dims as usize {
                return Err(KvError::Other(format!(
                    "vector dimension mismatch: expected {}, got {}",
                    expected_dims,
                    embedding.len()
                )));
            }
        }

        let embedding_bytes = Self::embedding_to_bytes(embedding);
        let dimensions = embedding.len() as i32;

        // Check if element already exists
        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM vector_sets WHERE key_id = ? AND element = ? LIMIT 1",
                params![key_id, element],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);

        if exists {
            // Update existing element
            conn.execute(
                "UPDATE vector_sets SET embedding = ?, dimensions = ?, quantization = ?, attributes = ?
                 WHERE key_id = ? AND element = ?",
                params![
                    embedding_bytes,
                    dimensions,
                    quantization.as_str(),
                    attributes,
                    key_id,
                    element
                ],
            )?;
            Ok(false) // Updated existing
        } else {
            // Insert new element
            conn.execute(
                "INSERT INTO vector_sets (key_id, element, embedding, dimensions, quantization, attributes, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
                params![
                    key_id,
                    element,
                    embedding_bytes,
                    dimensions,
                    quantization.as_str(),
                    attributes,
                    Self::now_ms()
                ],
            )?;
            Ok(true) // Added new
        }
    }

    /// VREM - Remove element from vector set
    #[cfg(feature = "vectors")]
    pub fn vrem(&self, key: &str, element: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let rows = conn.execute(
            "DELETE FROM vector_sets WHERE key_id IN (
                SELECT id FROM keys WHERE db = ? AND key = ?
             ) AND element = ?",
            params![self.selected_db, key, element],
        )?;

        Ok(rows > 0)
    }

    /// VCARD - Get cardinality (number of elements) in vector set
    #[cfg(feature = "vectors")]
    pub fn vcard(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ?",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .unwrap_or(0);

        Ok(count)
    }

    /// VDIM - Get dimensions of vectors in set
    #[cfg(feature = "vectors")]
    pub fn vdim(&self, key: &str) -> Result<Option<i32>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        conn.query_row(
            "SELECT v.dimensions FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ?
             LIMIT 1",
            params![self.selected_db, key],
            |row| row.get(0),
        )
        .optional()
        .map_err(Into::into)
    }

    /// VINFO - Get info about vector set
    #[cfg(feature = "vectors")]
    pub fn vinfo(&self, key: &str) -> Result<Option<VectorSetInfo>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get cardinality
        let cardinality: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ?",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .unwrap_or(0);

        if cardinality == 0 {
            return Ok(None);
        }

        // Get dimensions and quantization from first element
        let (dimensions, quant_str): (Option<i32>, String) = conn
            .query_row(
                "SELECT v.dimensions, v.quantization FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ?
                 LIMIT 1",
                params![self.selected_db, key],
                |row| Ok((row.get(0)?, row.get::<_, String>(1)?)),
            )
            .unwrap_or((None, "NOQUANT".to_string()));

        let quantization = VectorQuantization::from_str(&quant_str).unwrap_or_default();

        Ok(Some(VectorSetInfo {
            key: key.to_string(),
            cardinality,
            dimensions,
            quantization,
        }))
    }

    /// VEMB - Get embedding for an element
    #[cfg(feature = "vectors")]
    pub fn vemb(&self, key: &str, element: &str, raw: bool) -> Result<Option<Vec<u8>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let embedding_bytes: Option<Vec<u8>> = conn
            .query_row(
                "SELECT v.embedding FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ? AND v.element = ?
                 LIMIT 1",
                params![self.selected_db, key, element],
                |row| row.get(0),
            )
            .optional()?;

        if raw {
            Ok(embedding_bytes)
        } else {
            // Return as formatted float array string for non-raw
            Ok(embedding_bytes.map(|bytes| {
                let floats = Self::bytes_to_embedding(&bytes);
                let formatted: Vec<String> = floats.iter().map(|f| f.to_string()).collect();
                formatted.join(" ").into_bytes()
            }))
        }
    }

    /// VGETATTR - Get attributes for an element
    #[cfg(feature = "vectors")]
    pub fn vgetattr(&self, key: &str, element: &str) -> Result<Option<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        conn.query_row(
            "SELECT v.attributes FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ? AND v.element = ?
             LIMIT 1",
            params![self.selected_db, key, element],
            |row| row.get(0),
        )
        .optional()
        .map_err(Into::into)
    }

    /// VSETATTR - Set attributes for an element
    #[cfg(feature = "vectors")]
    pub fn vsetattr(&self, key: &str, element: &str, attributes: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let rows = conn.execute(
            "UPDATE vector_sets SET attributes = ?
             WHERE key_id IN (SELECT id FROM keys WHERE db = ? AND key = ?)
             AND element = ?",
            params![attributes, self.selected_db, key, element],
        )?;

        Ok(rows > 0)
    }

    /// VGET - Get embedding as f32 vector for an element (like vemb but returns Vec<f32>)
    #[cfg(feature = "vectors")]
    pub fn vget(&self, key: &str, element: &str) -> Result<Option<Vec<f32>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let embedding_bytes: Option<Vec<u8>> = conn
            .query_row(
                "SELECT v.embedding FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ? AND v.element = ?
                 LIMIT 1",
                params![self.selected_db, key, element],
                |row| row.get(0),
            )
            .optional()?;

        Ok(embedding_bytes.map(|bytes| Self::bytes_to_embedding(&bytes)))
    }

    /// VIDS - Get all element IDs in a vector set
    #[cfg(feature = "vectors")]
    pub fn vids(&self, key: &str) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let mut stmt = conn.prepare(
            "SELECT v.element FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ?",
        )?;

        let elements: Vec<String> = stmt
            .query_map(params![self.selected_db, key], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(elements)
    }

    /// VEXISTS - Check if element exists in vector set
    #[cfg(feature = "vectors")]
    pub fn vexists(&self, key: &str, element: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM vector_sets v
                 JOIN keys k ON v.key_id = k.id
                 WHERE k.db = ? AND k.key = ? AND v.element = ?
                 LIMIT 1",
                params![self.selected_db, key, element],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);

        Ok(exists)
    }

    /// VRANDMEMBER - Get random element(s) from vector set
    #[cfg(feature = "vectors")]
    pub fn vrandmember(&self, key: &str, count: Option<i64>) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let count = count.unwrap_or(1).max(1);

        let mut stmt = conn.prepare(
            "SELECT v.element FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ?
             ORDER BY RANDOM()
             LIMIT ?",
        )?;

        let elements: Vec<String> = stmt
            .query_map(params![self.selected_db, key, count], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(elements)
    }

    /// VSIM - Vector similarity search
    /// Returns elements similar to query vector, sorted by similarity score
    #[cfg(feature = "vectors")]
    pub fn vsim(
        &self,
        key: &str,
        query: VectorInput,
        count: Option<i64>,
        with_scores: bool,
        filter: Option<&str>,
    ) -> Result<Vec<VectorSimResult>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let count = count.unwrap_or(10);

        // Resolve query vector
        let query_embedding = match query {
            VectorInput::Values(v) => v,
            VectorInput::Fp32Blob(bytes) => Self::bytes_to_embedding(&bytes),
            VectorInput::Element(ref elem) => {
                // Get embedding from existing element
                let bytes: Vec<u8> = conn
                    .query_row(
                        "SELECT v.embedding FROM vector_sets v
                         JOIN keys k ON v.key_id = k.id
                         WHERE k.db = ? AND k.key = ? AND v.element = ?
                         LIMIT 1",
                        params![self.selected_db, key, elem],
                        |row| row.get(0),
                    )
                    .map_err(|_| KvError::Other(format!("element '{}' not found", elem)))?;
                Self::bytes_to_embedding(&bytes)
            }
        };

        if query_embedding.is_empty() {
            return Err(KvError::Other("query vector cannot be empty".to_string()));
        }

        // Get all vectors for the key
        let mut stmt = conn.prepare(
            "SELECT v.element, v.embedding, v.attributes
             FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ?",
        )?;

        let mut results: Vec<VectorSimResult> = stmt
            .query_map(params![self.selected_db, key], |row| {
                let element: String = row.get(0)?;
                let embedding_bytes: Vec<u8> = row.get(1)?;
                let attributes: Option<String> = row.get(2)?;
                Ok((element, embedding_bytes, attributes))
            })?
            .filter_map(|r| r.ok())
            .filter_map(|(element, embedding_bytes, attributes)| {
                let embedding = Self::bytes_to_embedding(&embedding_bytes);

                // Apply filter if provided (simple JSON attribute matching)
                if let Some(filter_expr) = filter {
                    if let Some(ref attrs) = attributes {
                        if !attrs.contains(filter_expr) {
                            return None;
                        }
                    } else {
                        return None;
                    }
                }

                // Calculate cosine similarity (default metric for Redis 8)
                let dot: f32 = query_embedding
                    .iter()
                    .zip(embedding.iter())
                    .map(|(a, b)| a * b)
                    .sum();
                let norm_a: f32 = query_embedding.iter().map(|x| x.powi(2)).sum::<f32>().sqrt();
                let norm_b: f32 = embedding.iter().map(|x| x.powi(2)).sum::<f32>().sqrt();

                let score = if norm_a == 0.0 || norm_b == 0.0 {
                    0.0
                } else {
                    (dot / (norm_a * norm_b)) as f64
                };

                Some(VectorSimResult {
                    element,
                    score,
                    attributes: if with_scores { attributes } else { None },
                })
            })
            .collect();

        // Sort by score (descending - higher similarity first)
        results.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results.truncate(count as usize);

        Ok(results)
    }

    // ========================================================================
    // Geo Commands (feature = "geo")
    // ========================================================================

    /// Helper to get or create a key for geo data (uses ZSet type like Redis)
    #[cfg(feature = "geo")]
    pub(crate) fn get_or_create_geo_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        use rusqlite::params;
        match conn
            .query_row(
                "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?
        {
            Some(id) => Ok(id),
            None => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                conn.execute(
                    "INSERT INTO keys (db, key, type, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                    params![self.selected_db, key, "zset", now, now],
                )?;
                Ok(conn.last_insert_rowid())
            }
        }
    }

    /// Helper to get key_id if exists (for read-only geo operations)
    #[cfg(feature = "geo")]
    pub(crate) fn get_geo_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        use rusqlite::params;
        Ok(conn
            .query_row(
                "SELECT id FROM keys WHERE db = ? AND key = ? LIMIT 1",
                params![self.selected_db, key],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Haversine formula to calculate distance between two points in meters
    #[cfg(feature = "geo")]
    pub(crate) fn haversine(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
        const EARTH_RADIUS_M: f64 = 6371000.0;
        let lat1_rad = lat1.to_radians();
        let lat2_rad = lat2.to_radians();
        let delta_lat = (lat2 - lat1).to_radians();
        let delta_lon = (lon2 - lon1).to_radians();

        let a = (delta_lat / 2.0).sin().powi(2)
            + lat1_rad.cos() * lat2_rad.cos() * (delta_lon / 2.0).sin().powi(2);
        let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());

        EARTH_RADIUS_M * c
    }

    /// Encode longitude/latitude as an 11-character geohash
    #[cfg(feature = "geo")]
    pub(crate) fn encode_geohash(lon: f64, lat: f64) -> String {
        const BASE32: &[u8] = b"0123456789bcdefghjkmnpqrstuvwxyz";
        let mut hash = String::with_capacity(11);
        let mut min_lon = -180.0;
        let mut max_lon = 180.0;
        let mut min_lat = -90.0;
        let mut max_lat = 90.0;
        let mut is_lon = true;
        let mut bits = 0u8;
        let mut bit_count = 0;

        for _ in 0..55 {
            // 55 bits = 11 chars * 5 bits
            if is_lon {
                let mid = (min_lon + max_lon) / 2.0;
                if lon >= mid {
                    bits = (bits << 1) | 1;
                    min_lon = mid;
                } else {
                    bits <<= 1;
                    max_lon = mid;
                }
            } else {
                let mid = (min_lat + max_lat) / 2.0;
                if lat >= mid {
                    bits = (bits << 1) | 1;
                    min_lat = mid;
                } else {
                    bits <<= 1;
                    max_lat = mid;
                }
            }
            is_lon = !is_lon;
            bit_count += 1;

            if bit_count == 5 {
                hash.push(BASE32[bits as usize] as char);
                bits = 0;
                bit_count = 0;
            }
        }
        hash
    }

    /// Compute bounding box for radius query (returns min_lon, max_lon, min_lat, max_lat)
    #[cfg(feature = "geo")]
    pub(crate) fn bounding_box(lon: f64, lat: f64, radius_m: f64) -> (f64, f64, f64, f64) {
        // Approximate: 111320 meters per degree latitude
        let lat_delta = radius_m / 111320.0;
        // Longitude degrees shrink toward poles
        let lon_delta = radius_m / (111320.0 * lat.to_radians().cos().abs().max(0.0001));

        (
            (lon - lon_delta).max(-180.0),
            (lon + lon_delta).min(180.0),
            (lat - lat_delta).max(-85.05112878),
            (lat + lat_delta).min(85.05112878),
        )
    }

    /// Validate geo coordinates (Redis limits)
    #[cfg(feature = "geo")]
    pub(crate) fn validate_coords(lon: f64, lat: f64) -> Result<()> {
        if !(-180.0..=180.0).contains(&lon) {
            return Err(KvError::Other(
                "ERR invalid longitude, must be between -180 and 180".to_string(),
            ));
        }
        if !(-85.05112878..=85.05112878).contains(&lat) {
            return Err(KvError::Other(
                "ERR invalid latitude, must be between -85.05112878 and 85.05112878".to_string(),
            ));
        }
        Ok(())
    }
}
