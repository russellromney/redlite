//! Geospatial Operations
//!
//! This module implements Redis geospatial commands.

use rusqlite::{params, Connection};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::KeyType;

impl Db {
    pub fn geoadd(
        &self,
        key: &str,
        members: &[(f64, f64, &str)], // (lon, lat, member)
        nx: bool,
        xx: bool,
        ch: bool,
    ) -> Result<i64> {
        use rusqlite::params;

        // Validate all coordinates first
        for (lon, lat, _) in members {
            Self::validate_coords(*lon, *lat)?;
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
        let key_id = self.get_or_create_geo_key(&conn, key)?;

        let mut count = 0i64;

        for (lon, lat, member) in members {
            let geohash = Self::encode_geohash(*lon, *lat);

            // Check if member exists
            let existing: Option<i64> = conn
                .query_row(
                    "SELECT id FROM geo_data WHERE key_id = ?1 AND member = ?2",
                    params![key_id, member],
                    |row| row.get(0),
                )
                .ok();

            match (existing, nx, xx) {
                // NX: only add if doesn't exist
                (Some(_), true, _) => continue,
                // XX: only update if exists
                (None, _, true) => continue,
                // Update existing
                (Some(geo_id), _, _) => {
                    let changed = conn.execute(
                        "UPDATE geo_data SET longitude = ?1, latitude = ?2, geohash = ?3
                         WHERE id = ?4",
                        params![lon, lat, geohash, geo_id],
                    )?;
                    // Update R*Tree entry
                    conn.execute(
                        "UPDATE geo_rtree SET min_lon = ?1, max_lon = ?1, min_lat = ?2, max_lat = ?2
                         WHERE id = ?3",
                        params![lon, lat, geo_id],
                    )?;
                    if ch && changed > 0 {
                        count += 1;
                    }
                }
                // Insert new
                (None, _, _) => {
                    conn.execute(
                        "INSERT INTO geo_data (key_id, member, longitude, latitude, geohash)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![key_id, member, lon, lat, geohash],
                    )?;
                    let geo_id = conn.last_insert_rowid();
                    // Insert into R*Tree
                    conn.execute(
                        "INSERT INTO geo_rtree (id, min_lon, max_lon, min_lat, max_lat)
                         VALUES (?1, ?2, ?2, ?3, ?3)",
                        params![geo_id, lon, lat],
                    )?;
                    count += 1;
                }
            }
        }

        Ok(count)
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

    /// GEOPOS key member [member ...]
    /// Returns array of [longitude, latitude] or nil for each member
    #[cfg(feature = "geo")]
    pub fn geopos(&self, key: &str, members: &[&str]) -> Result<Vec<Option<(f64, f64)>>> {
        use rusqlite::params;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = match self.get_geo_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(members.iter().map(|_| None).collect()),
        };

        let mut results = Vec::with_capacity(members.len());
        for member in members {
            let coords: Option<(f64, f64)> = conn
                .query_row(
                    "SELECT longitude, latitude FROM geo_data WHERE key_id = ?1 AND member = ?2",
                    params![key_id, member],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .ok();
            results.push(coords);
        }
        Ok(results)
    }

    /// GEODIST key member1 member2 [M|KM|MI|FT]
    /// Returns distance between two members, or nil if either doesn't exist
    #[cfg(feature = "geo")]
    pub fn geodist(
        &self,
        key: &str,
        member1: &str,
        member2: &str,
        unit: crate::types::GeoUnit,
    ) -> Result<Option<f64>> {
        use rusqlite::params;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = match self.get_geo_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let get_coords = |member: &str| -> Option<(f64, f64)> {
            conn.query_row(
                "SELECT longitude, latitude FROM geo_data WHERE key_id = ?1 AND member = ?2",
                params![key_id, member],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .ok()
        };

        let (lon1, lat1) = match get_coords(member1) {
            Some(c) => c,
            None => return Ok(None),
        };
        let (lon2, lat2) = match get_coords(member2) {
            Some(c) => c,
            None => return Ok(None),
        };

        let dist_m = Self::haversine(lon1, lat1, lon2, lat2);
        Ok(Some(unit.from_meters(dist_m)))
    }

    /// GEOHASH key member [member ...]
    /// Returns geohash strings for each member
    #[cfg(feature = "geo")]
    pub fn geohash(&self, key: &str, members: &[&str]) -> Result<Vec<Option<String>>> {
        use rusqlite::params;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = match self.get_geo_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(members.iter().map(|_| None).collect()),
        };

        let mut results = Vec::with_capacity(members.len());
        for member in members {
            let hash: Option<String> = conn
                .query_row(
                    "SELECT geohash FROM geo_data WHERE key_id = ?1 AND member = ?2",
                    params![key_id, member],
                    |row| row.get(0),
                )
                .ok();
            results.push(hash);
        }
        Ok(results)
    }

    /// GEOSEARCH key FROMMEMBER member | FROMLONLAT lon lat
    ///            BYRADIUS radius M|KM|MI|FT | BYBOX width height M|KM|MI|FT
    ///            [ASC|DESC] [COUNT n [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]
    #[cfg(feature = "geo")]
    pub fn geosearch(
        &self,
        key: &str,
        options: &crate::types::GeoSearchOptions,
    ) -> Result<Vec<crate::types::GeoMember>> {
        use rusqlite::params;

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = match self.get_geo_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Get center coordinates
        let (center_lon, center_lat) = if let Some(ref member) = options.from_member {
            conn.query_row(
                "SELECT longitude, latitude FROM geo_data WHERE key_id = ?1 AND member = ?2",
                params![key_id, member],
                |row| Ok((row.get::<_, f64>(0)?, row.get::<_, f64>(1)?)),
            )
            .map_err(|_| KvError::Other("ERR member not found".to_string()))?
        } else if let Some((lon, lat)) = options.from_lonlat {
            Self::validate_coords(lon, lat)?;
            (lon, lat)
        } else {
            return Err(KvError::Other(
                "ERR FROMMEMBER or FROMLONLAT required".to_string(),
            ));
        };

        // Get search area
        let (radius_m, is_box, box_dims) = if let Some((radius, unit)) = options.by_radius {
            (unit.to_meters(radius), false, (0.0, 0.0))
        } else if let Some((width, height, unit)) = options.by_box {
            // For box, use diagonal/2 as radius for R*Tree pre-filter
            let w_m = unit.to_meters(width);
            let h_m = unit.to_meters(height);
            let radius = (w_m * w_m + h_m * h_m).sqrt() / 2.0;
            (radius, true, (w_m, h_m))
        } else {
            return Err(KvError::Other(
                "ERR BYRADIUS or BYBOX required".to_string(),
            ));
        };

        // Compute bounding box for R*Tree query
        let (min_lon, max_lon, min_lat, max_lat) =
            Self::bounding_box(center_lon, center_lat, radius_m);

        // Query R*Tree for candidates, then join with geo_data
        let mut stmt = conn.prepare(
            "SELECT g.member, g.longitude, g.latitude, g.geohash
             FROM geo_data g
             INNER JOIN geo_rtree r ON g.id = r.id
             WHERE g.key_id = ?1
               AND r.min_lon >= ?2 AND r.max_lon <= ?3
               AND r.min_lat >= ?4 AND r.max_lat <= ?5",
        )?;

        let candidates = stmt.query_map(
            params![key_id, min_lon, max_lon, min_lat, max_lat],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, f64>(1)?,
                    row.get::<_, f64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )?;

        let mut results: Vec<crate::types::GeoMember> = Vec::new();

        for candidate in candidates {
            let (member, lon, lat, geohash) = candidate?;
            let dist_m = Self::haversine(center_lon, center_lat, lon, lat);

            // Apply precise filter
            let in_range = if is_box {
                // Box filter: check if within box dimensions
                let (box_w_m, box_h_m) = box_dims;
                let dx = Self::haversine(center_lon, center_lat, lon, center_lat);
                let dy = Self::haversine(center_lon, center_lat, center_lon, lat);
                dx <= box_w_m / 2.0 && dy <= box_h_m / 2.0
            } else {
                dist_m <= radius_m
            };

            if in_range {
                results.push(crate::types::GeoMember {
                    member,
                    longitude: lon,
                    latitude: lat,
                    geohash: if options.with_hash {
                        Some(geohash)
                    } else {
                        None
                    },
                    distance: if options.with_dist {
                        // Convert to requested unit (default meters)
                        let unit = options
                            .by_radius
                            .map(|(_, u)| u)
                            .or(options.by_box.map(|(_, _, u)| u))
                            .unwrap_or(crate::types::GeoUnit::Meters);
                        Some(unit.from_meters(dist_m))
                    } else {
                        None
                    },
                });
            }
        }

        // Sort by distance
        results.sort_by(|a, b| {
            let dist_a = Self::haversine(center_lon, center_lat, a.longitude, a.latitude);
            let dist_b = Self::haversine(center_lon, center_lat, b.longitude, b.latitude);
            if options.ascending {
                dist_a.partial_cmp(&dist_b).unwrap_or(std::cmp::Ordering::Equal)
            } else {
                dist_b.partial_cmp(&dist_a).unwrap_or(std::cmp::Ordering::Equal)
            }
        });

        // Apply COUNT limit
        if let Some(count) = options.count {
            results.truncate(count);
        }

        Ok(results)
    }

    /// GEOSEARCHSTORE dest src [options] [STOREDIST]
    /// Store results as sorted set with geohash or distance as score
    #[cfg(feature = "geo")]
    pub fn geosearchstore(
        &self,
        dest: &str,
        src: &str,
        options: &crate::types::GeoSearchOptions,
        store_dist: bool,
    ) -> Result<i64> {
        // Need with_dist and with_hash for score calculation
        let mut opts = options.clone();
        opts.with_dist = true;
        opts.with_hash = true;

        // Search source
        let results = self.geosearch(src, &opts)?;
        let count = results.len() as i64;

        if results.is_empty() {
            // Delete dest if no results
            self.del(&[dest])?;
            return Ok(0);
        }

        // Store as sorted set using ZMember
        let members: Vec<crate::types::ZMember> = results
            .iter()
            .map(|m| {
                let score = if store_dist {
                    m.distance.unwrap_or(0.0)
                } else {
                    // Use geohash as score (convert first 8 chars to integer-ish)
                    let hash = m.geohash.as_deref().unwrap_or("");
                    hash.chars().take(8).fold(0.0, |acc, c| {
                        acc * 32.0 + (c.to_digit(36).unwrap_or(0) as f64)
                    })
                };
                crate::types::ZMember::new(score, m.member.as_bytes().to_vec())
            })
            .collect();

        // Delete existing dest and add new members
        self.del(&[dest])?;
        self.zadd(dest, &members)?;

        Ok(count)
    }

    // ========================================================================
    // HyperLogLog Commands (Probabilistic Cardinality)
    // ========================================================================

    /// HyperLogLog precision: 2^14 = 16384 registers
    const HLL_P: u8 = 14;
    /// Number of registers
    pub(crate) const HLL_M: usize = 1 << 14; // 16384

    /// Hash an element and return (register_index, leading_zeros + 1)
    pub(crate) fn hll_hash(element: &[u8]) -> (usize, u8) {
        // Use std hash for simplicity (deterministic for same input)
        use std::hash::{Hash, Hasher};
        use std::collections::hash_map::DefaultHasher;

        let mut hasher = DefaultHasher::new();
        element.hash(&mut hasher);
        let hash = hasher.finish();

        // First HLL_P bits = register index
        let index = (hash >> (64 - Self::HLL_P)) as usize;
        // Remaining bits for leading zeros calculation
        let w = (hash << Self::HLL_P) | (1 << (Self::HLL_P - 1));
        let leading_zeros = w.leading_zeros() as u8 + 1;
        (index, leading_zeros.min(63)) // Cap at 63 (6 bits max)
    }

    /// Estimate cardinality from registers using HyperLogLog++ algorithm
    pub(crate) fn hll_estimate(registers: &[u8]) -> f64 {
        let m = registers.len() as f64;
        // Alpha constant for bias correction
        let alpha = 0.7213 / (1.0 + 1.079 / m);

        // Harmonic mean
        let sum: f64 = registers.iter().map(|&r| 2f64.powi(-(r as i32))).sum();
        let raw = alpha * m * m / sum;

        // Small range correction (linear counting)
        let zeros = registers.iter().filter(|&&r| r == 0).count() as f64;
        if raw <= 2.5 * m && zeros > 0.0 {
            return m * (m / zeros).ln();
        }

        // Large range correction (not needed for 64-bit hash)
        raw
    }

    /// Create HLL key helper
    pub(crate) fn create_hll_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();
        conn.execute(
            "INSERT INTO keys (db, key, type, updated_at, version) VALUES (?1, ?2, ?3, ?4, 1)",
            params![db, key, KeyType::Hll as i32, now],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// Get or create HLL key helper
    pub(crate) fn get_or_create_hll_key(&self, conn: &Connection, key: &str) -> Result<i64> {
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
                        return self.create_hll_key(conn, key);
                    }
                }
                if key_type != KeyType::Hll as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_hll_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Get HLL key_id if it exists and is HLL type
    pub(crate) fn get_hll_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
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
                if key_type != KeyType::Hll as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}
