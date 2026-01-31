//! Vector Operations
//!
//! This module implements Redis-compatible vector set commands with optional
//! HNSW ANN indexing for O(log n) similarity search on large vector sets.

use rusqlite::{params, Connection, OptionalExtension};

use super::Db;
use crate::error::{KvError, Result};
#[cfg(feature = "vectors")]
use crate::types::{VectorInput, VectorQuantization, VectorSetInfo, VectorSimResult};

// ========================================================================
// HNSW ANN Cache (feature = "vectors")
// ========================================================================

#[cfg(feature = "vectors")]
use hnsw_rs::prelude::{DistCosine, DistDot, DistL2};
#[cfg(feature = "vectors")]
use hnsw_rs::hnsw::Hnsw;
#[cfg(feature = "vectors")]
use std::collections::{HashMap, HashSet};
#[cfg(feature = "vectors")]
use std::sync::Arc;

/// HNSW tuning parameters (matching redkart)
#[cfg(feature = "vectors")]
const HNSW_THRESHOLD: usize = 64;
#[cfg(feature = "vectors")]
const HNSW_MAX_NB_CONN: usize = 16;
#[cfg(feature = "vectors")]
const HNSW_EF_CONSTRUCTION: usize = 200;
#[cfg(feature = "vectors")]
const HNSW_MAX_LAYERS: usize = 16;
#[cfg(feature = "vectors")]
const HNSW_EF_SEARCH: usize = 50;
#[cfg(feature = "vectors")]
const TOMBSTONE_REBUILD_RATIO: f64 = 0.20;

/// Distance metric for similarity search
#[cfg(feature = "vectors")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DistanceMetric {
    Cosine,
    L2,
    IP,
}

#[cfg(feature = "vectors")]
impl DistanceMetric {
    pub fn from_str(s: &str) -> Self {
        match s.to_uppercase().as_str() {
            "L2" => DistanceMetric::L2,
            "IP" => DistanceMetric::IP,
            _ => DistanceMetric::Cosine,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            DistanceMetric::Cosine => "COSINE",
            DistanceMetric::L2 => "L2",
            DistanceMetric::IP => "IP",
        }
    }
}

/// HNSW index dispatched over distance metrics
#[cfg(feature = "vectors")]
enum HnswIndex {
    Cosine(Hnsw<'static, f32, DistCosine>),
    L2(Hnsw<'static, f32, DistL2>),
    IP(Hnsw<'static, f32, DistDot>),
}

#[cfg(feature = "vectors")]
impl HnswIndex {
    fn new(metric: DistanceMetric, max_elements: usize) -> Self {
        match metric {
            DistanceMetric::Cosine => HnswIndex::Cosine(Hnsw::new(
                HNSW_MAX_NB_CONN,
                max_elements,
                HNSW_MAX_LAYERS,
                HNSW_EF_CONSTRUCTION,
                DistCosine,
            )),
            DistanceMetric::L2 => HnswIndex::L2(Hnsw::new(
                HNSW_MAX_NB_CONN,
                max_elements,
                HNSW_MAX_LAYERS,
                HNSW_EF_CONSTRUCTION,
                DistL2,
            )),
            DistanceMetric::IP => HnswIndex::IP(Hnsw::new(
                HNSW_MAX_NB_CONN,
                max_elements,
                HNSW_MAX_LAYERS,
                HNSW_EF_CONSTRUCTION,
                DistDot,
            )),
        }
    }

    fn insert(&self, data: &[f32], id: usize) {
        match self {
            HnswIndex::Cosine(h) => h.insert((data, id)),
            HnswIndex::L2(h) => h.insert((data, id)),
            HnswIndex::IP(h) => h.insert((data, id)),
        }
    }

    fn search(&self, query: &[f32], k: usize) -> Vec<(usize, f32)> {
        let neighbours = match self {
            HnswIndex::Cosine(h) => h.search(query, k, HNSW_EF_SEARCH),
            HnswIndex::L2(h) => h.search(query, k, HNSW_EF_SEARCH),
            HnswIndex::IP(h) => h.search(query, k, HNSW_EF_SEARCH),
        };
        neighbours
            .into_iter()
            .map(|n| (n.d_id, n.distance))
            .collect()
    }
}

/// In-memory vector cache with optional HNSW acceleration.
/// SQLite remains the source of truth; this cache accelerates VSIM.
#[cfg(feature = "vectors")]
pub(crate) struct VectorCache {
    dimensions: usize,
    metric: DistanceMetric,
    hnsw: Option<HnswIndex>,
    id_to_dataid: HashMap<String, usize>,
    dataid_to_id: Vec<String>,
    embeddings: HashMap<String, Vec<f32>>,
    attributes: HashMap<String, Option<String>>,
    tombstones: HashSet<usize>,
    next_dataid: usize,
}

#[cfg(feature = "vectors")]
impl VectorCache {
    /// Build cache from a set of vectors loaded from SQLite
    fn from_vectors(
        dimensions: usize,
        metric: DistanceMetric,
        vectors: Vec<(String, Vec<f32>, Option<String>)>,
    ) -> Self {
        let card = vectors.len();
        let mut id_to_dataid = HashMap::with_capacity(card);
        let mut dataid_to_id = Vec::with_capacity(card);
        let mut embeddings = HashMap::with_capacity(card);
        let mut attributes = HashMap::with_capacity(card);

        for (element, emb, attrs) in &vectors {
            let dataid = dataid_to_id.len();
            id_to_dataid.insert(element.clone(), dataid);
            dataid_to_id.push(element.clone());
            embeddings.insert(element.clone(), emb.clone());
            attributes.insert(element.clone(), attrs.clone());
        }

        let hnsw = if card >= HNSW_THRESHOLD {
            let max_elements = (card * 2).max(1000);
            let index = HnswIndex::new(metric, max_elements);
            for (element, emb, _) in &vectors {
                let dataid = id_to_dataid[element];
                index.insert(emb, dataid);
            }
            Some(index)
        } else {
            None
        };

        VectorCache {
            dimensions,
            metric,
            hnsw,
            id_to_dataid,
            dataid_to_id,
            embeddings,
            attributes,
            tombstones: HashSet::new(),
            next_dataid: card,
        }
    }

    /// Add or update a vector in the cache
    fn add(&mut self, element: String, embedding: Vec<f32>, attrs: Option<String>) -> bool {
        let is_new = !self.embeddings.contains_key(&element);

        if !is_new {
            // Tombstone old dataid (HNSW can't delete points)
            if let Some(&old_dataid) = self.id_to_dataid.get(&element) {
                self.tombstones.insert(old_dataid);
            }
        }

        let dataid = self.next_dataid;
        self.next_dataid += 1;

        // Insert into HNSW before storing
        if let Some(ref hnsw) = self.hnsw {
            hnsw.insert(&embedding, dataid);
        }

        // Update ID mappings
        self.id_to_dataid.insert(element.clone(), dataid);
        while self.dataid_to_id.len() <= dataid {
            self.dataid_to_id.push(String::new());
        }
        self.dataid_to_id[dataid] = element.clone();

        // Store embedding and attributes
        self.embeddings.insert(element.clone(), embedding);
        self.attributes.insert(element, attrs);

        // Build HNSW if we just crossed the threshold
        if self.hnsw.is_none() && self.embeddings.len() >= HNSW_THRESHOLD {
            self.rebuild_hnsw();
        }

        // Rebuild if tombstone ratio is too high
        if self.should_rebuild() {
            self.rebuild_hnsw();
        }

        is_new
    }

    /// Remove a vector from the cache (tombstone-based)
    fn remove(&mut self, element: &str) -> bool {
        if let Some(&dataid) = self.id_to_dataid.get(element) {
            self.tombstones.insert(dataid);
            self.id_to_dataid.remove(element);
            self.embeddings.remove(element);
            self.attributes.remove(element);

            if self.should_rebuild() {
                self.rebuild_hnsw();
            }
            true
        } else {
            false
        }
    }

    /// Search for k nearest neighbors
    fn search(
        &self,
        query: &[f32],
        k: usize,
        with_scores: bool,
        filter: Option<&str>,
    ) -> Vec<VectorSimResult> {
        if query.len() != self.dimensions {
            return vec![];
        }

        if let Some(ref hnsw) = self.hnsw {
            // HNSW search: over-fetch to account for tombstones and filtered results
            // Use 2x tombstones + 3x k as margin (capped at total elements)
            let search_k = (k + 2 * self.tombstones.len() + k).min(self.next_dataid);
            let raw_results = hnsw.search(query, search_k);

            let mut results: Vec<VectorSimResult> = raw_results
                .into_iter()
                .filter(|(did, _)| !self.tombstones.contains(did))
                .filter_map(|(did, distance)| {
                    if did >= self.dataid_to_id.len() {
                        return None;
                    }
                    let element = &self.dataid_to_id[did];
                    if element.is_empty() {
                        return None;
                    }

                    let attrs = self.attributes.get(element).cloned().flatten();

                    // Apply filter
                    if let Some(filter_expr) = filter {
                        if let Some(ref a) = attrs {
                            if !a.contains(filter_expr) {
                                return None;
                            }
                        } else {
                            return None;
                        }
                    }

                    let score = self.convert_distance(distance);
                    Some(VectorSimResult {
                        element: element.clone(),
                        score,
                        attributes: if with_scores { attrs } else { None },
                    })
                })
                .collect();

            // Sort by metric: ascending for L2 (smaller distance = more similar),
            // descending for Cosine/IP (larger score = more similar)
            match self.metric {
                DistanceMetric::L2 => results.sort_by(|a, b| {
                    a.score
                        .partial_cmp(&b.score)
                        .unwrap_or(std::cmp::Ordering::Equal)
                }),
                _ => results.sort_by(|a, b| {
                    b.score
                        .partial_cmp(&a.score)
                        .unwrap_or(std::cmp::Ordering::Equal)
                }),
            }
            results.truncate(k);
            results
        } else {
            // Brute-force fallback for small sets
            self.brute_force_search(query, k, with_scores, filter)
        }
    }

    /// Brute-force search (used for sets below HNSW_THRESHOLD)
    fn brute_force_search(
        &self,
        query: &[f32],
        k: usize,
        with_scores: bool,
        filter: Option<&str>,
    ) -> Vec<VectorSimResult> {
        let mut results: Vec<VectorSimResult> = self
            .embeddings
            .iter()
            .filter_map(|(element, embedding)| {
                let attrs = self.attributes.get(element).cloned().flatten();

                // Apply filter
                if let Some(filter_expr) = filter {
                    if let Some(ref a) = attrs {
                        if !a.contains(filter_expr) {
                            return None;
                        }
                    } else {
                        return None;
                    }
                }

                let score = self.calculate_score(query, embedding);
                Some(VectorSimResult {
                    element: element.clone(),
                    score,
                    attributes: if with_scores { attrs } else { None },
                })
            })
            .collect();

        // Sort by score (descending for similarity, ascending for distance)
        match self.metric {
            DistanceMetric::L2 => results.sort_by(|a, b| {
                a.score
                    .partial_cmp(&b.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }),
            _ => results.sort_by(|a, b| {
                b.score
                    .partial_cmp(&a.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }),
        }
        results.truncate(k);
        results
    }

    /// Calculate similarity/distance score between query and vector
    fn calculate_score(&self, query: &[f32], vector: &[f32]) -> f64 {
        match self.metric {
            DistanceMetric::Cosine => {
                let dot: f32 = query.iter().zip(vector.iter()).map(|(a, b)| a * b).sum();
                let norm_a: f32 = query.iter().map(|x| x.powi(2)).sum::<f32>().sqrt();
                let norm_b: f32 = vector.iter().map(|x| x.powi(2)).sum::<f32>().sqrt();
                if norm_a == 0.0 || norm_b == 0.0 {
                    0.0
                } else {
                    (dot / (norm_a * norm_b)) as f64
                }
            }
            DistanceMetric::L2 => {
                let sum: f32 = query
                    .iter()
                    .zip(vector.iter())
                    .map(|(a, b)| (a - b).powi(2))
                    .sum();
                sum.sqrt() as f64
            }
            DistanceMetric::IP => {
                let dot: f32 = query.iter().zip(vector.iter()).map(|(a, b)| a * b).sum();
                dot as f64
            }
        }
    }

    /// Convert HNSW distance to similarity score
    fn convert_distance(&self, distance: f32) -> f64 {
        match self.metric {
            // DistCosine returns 1 - cos_sim
            DistanceMetric::Cosine => (1.0 - distance) as f64,
            // DistL2 returns euclidean distance
            DistanceMetric::L2 => distance as f64,
            // DistDot returns 1 - dot_product
            DistanceMetric::IP => (1.0 - distance) as f64,
        }
    }

    fn should_rebuild(&self) -> bool {
        if self.next_dataid == 0 {
            return false;
        }
        (self.tombstones.len() as f64) / (self.next_dataid as f64) > TOMBSTONE_REBUILD_RATIO
    }

    fn rebuild_hnsw(&mut self) {
        let card = self.embeddings.len();

        // Reset ID mappings
        self.id_to_dataid.clear();
        self.dataid_to_id.clear();
        self.tombstones.clear();
        self.next_dataid = 0;

        for key in self.embeddings.keys() {
            self.id_to_dataid.insert(key.clone(), self.next_dataid);
            self.dataid_to_id.push(key.clone());
            self.next_dataid += 1;
        }

        if card >= HNSW_THRESHOLD {
            let max_elements = (card * 2).max(1000);
            let index = HnswIndex::new(self.metric, max_elements);
            for (element, embedding) in &self.embeddings {
                let dataid = self.id_to_dataid[element];
                index.insert(embedding, dataid);
            }
            self.hnsw = Some(index);
        } else {
            self.hnsw = None;
        }
    }

    /// Number of live vectors in the cache
    fn card(&self) -> usize {
        self.embeddings.len()
    }

    /// Whether an HNSW index is active
    #[cfg(test)]
    fn has_hnsw(&self) -> bool {
        self.hnsw.is_some()
    }

    /// Number of tombstones (for testing)
    #[cfg(test)]
    fn tombstone_count(&self) -> usize {
        self.tombstones.len()
    }
}

// ========================================================================
// Db methods
// ========================================================================

impl Db {
    #[cfg(feature = "vectors")]
    pub(crate) fn embedding_to_bytes(embedding: &[f32]) -> Vec<u8> {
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

    // ========================================================================
    // Vector Cache Helpers
    // ========================================================================

    /// Load all vectors for a key from SQLite and build a VectorCache
    #[cfg(feature = "vectors")]
    fn load_vector_cache(
        &self,
        conn: &Connection,
        key: &str,
    ) -> Result<Option<Arc<parking_lot::RwLock<VectorCache>>>> {
        let mut stmt = conn.prepare(
            "SELECT v.element, v.embedding, v.attributes, v.dimensions, v.distance_metric
             FROM vector_sets v
             JOIN keys k ON v.key_id = k.id
             WHERE k.db = ? AND k.key = ?",
        )?;

        let mut distance_metric = DistanceMetric::Cosine;
        let vectors: Vec<(String, Vec<f32>, Option<String>)> = stmt
            .query_map(params![self.selected_db, key], |row| {
                let element: String = row.get(0)?;
                let embedding_bytes: Vec<u8> = row.get(1)?;
                let attributes: Option<String> = row.get(2)?;
                let metric_str: Option<String> = row.get(4)?;
                Ok((element, embedding_bytes, attributes, metric_str))
            })?
            .filter_map(|r| r.ok())
            .map(|(element, bytes, attrs, metric_str)| {
                if let Some(ref ms) = metric_str {
                    distance_metric = DistanceMetric::from_str(ms);
                }
                let embedding = Self::bytes_to_embedding(&bytes);
                (element, embedding, attrs)
            })
            .collect();

        if vectors.is_empty() {
            return Ok(None);
        }

        let dimensions = vectors[0].1.len();
        let cache = VectorCache::from_vectors(dimensions, distance_metric, vectors);
        let cached = Arc::new(parking_lot::RwLock::new(cache));

        // Store in cache
        let cache_key = (self.selected_db, key.to_string());
        self.core.vector_cache.insert(cache_key, cached.clone());

        Ok(Some(cached))
    }

    /// Get cached vector index, loading from SQLite on cache miss
    #[cfg(feature = "vectors")]
    fn vector_cache_get_or_load(
        &self,
        conn: &Connection,
        key: &str,
    ) -> Result<Option<Arc<parking_lot::RwLock<VectorCache>>>> {
        let cache_key = (self.selected_db, key.to_string());

        if let Some(entry) = self.core.vector_cache.get(&cache_key) {
            return Ok(Some(entry.value().clone()));
        }

        self.load_vector_cache(conn, key)
    }

    /// Evict a key from the vector cache
    #[cfg(feature = "vectors")]
    pub(crate) fn vector_cache_evict(&self, key: &str) {
        let cache_key = (self.selected_db, key.to_string());
        self.core.vector_cache.remove(&cache_key);
    }

    /// Clear all vector caches (used by flushdb/flushall)
    #[cfg(feature = "vectors")]
    pub(crate) fn vector_cache_clear(&self) {
        self.core.vector_cache.clear();
    }

    // ========================================================================
    // V* Commands
    // ========================================================================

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

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<bool> {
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
            }

            // Bump version and updated_at
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![Self::now_ms(), key_id],
            )?;

            Ok(!exists)
        })();

        match result {
            Ok(val) => {
                conn.execute_batch("COMMIT")?;

                // Update HNSW cache if it exists (lazy: don't create cache on VADD)
                let cache_key = (self.selected_db, key.to_string());
                if let Some(entry) = self.core.vector_cache.get(&cache_key) {
                    let mut cache = entry.value().write();
                    cache.add(
                        element.to_string(),
                        embedding.to_vec(),
                        attributes.map(|s| s.to_string()),
                    );
                }

                Ok(val)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// VREM - Remove element from vector set
    #[cfg(feature = "vectors")]
    pub fn vrem(&self, key: &str, element: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let rows = conn.execute(
            "DELETE FROM vector_sets WHERE key_id = ? AND element = ?",
            params![key_id, element],
        )?;

        if rows > 0 {
            // Bump version and updated_at
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![Self::now_ms(), key_id],
            )?;

            // Update HNSW cache if it exists
            let cache_key = (self.selected_db, key.to_string());
            if let Some(entry) = self.core.vector_cache.get(&cache_key) {
                let mut cache = entry.value().write();
                cache.remove(element);
                // Evict cache if set is now empty
                if cache.card() == 0 {
                    drop(cache);
                    drop(entry);
                    self.vector_cache_evict(key);
                }
            }
        }

        Ok(rows > 0)
    }

    /// VCARD - Get cardinality (number of elements) in vector set
    #[cfg(feature = "vectors")]
    pub fn vcard(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM vector_sets WHERE key_id = ?",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// VDIM - Get dimensions of vectors in set
    #[cfg(feature = "vectors")]
    pub fn vdim(&self, key: &str) -> Result<Option<i32>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        conn.query_row(
            "SELECT dimensions FROM vector_sets WHERE key_id = ? LIMIT 1",
            params![key_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(Into::into)
    }

    /// VINFO - Get info about vector set
    #[cfg(feature = "vectors")]
    pub fn vinfo(&self, key: &str) -> Result<Option<VectorSetInfo>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        // Get cardinality
        let cardinality: i64 = conn.query_row(
            "SELECT COUNT(*) FROM vector_sets WHERE key_id = ?",
            params![key_id],
            |row| row.get(0),
        )?;

        if cardinality == 0 {
            return Ok(None);
        }

        // Get dimensions and quantization from first element
        let (dimensions, quant_str): (Option<i32>, String) = conn.query_row(
            "SELECT dimensions, quantization FROM vector_sets WHERE key_id = ? LIMIT 1",
            params![key_id],
            |row| Ok((row.get(0)?, row.get::<_, String>(1)?)),
        )?;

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

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let embedding_bytes: Option<Vec<u8>> = conn
            .query_row(
                "SELECT embedding FROM vector_sets WHERE key_id = ? AND element = ? LIMIT 1",
                params![key_id, element],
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

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        conn.query_row(
            "SELECT attributes FROM vector_sets WHERE key_id = ? AND element = ? LIMIT 1",
            params![key_id, element],
            |row| row.get(0),
        )
        .optional()
        .map_err(Into::into)
    }

    /// VSETATTR - Set attributes for an element
    #[cfg(feature = "vectors")]
    pub fn vsetattr(&self, key: &str, element: &str, attributes: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let rows = conn.execute(
            "UPDATE vector_sets SET attributes = ? WHERE key_id = ? AND element = ?",
            params![attributes, key_id, element],
        )?;

        if rows > 0 {
            // Bump version and updated_at
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![Self::now_ms(), key_id],
            )?;

            // Update cache if it exists (attributes don't affect HNSW, just stored data)
            let cache_key = (self.selected_db, key.to_string());
            if let Some(entry) = self.core.vector_cache.get(&cache_key) {
                let mut cache = entry.value().write();
                cache
                    .attributes
                    .insert(element.to_string(), Some(attributes.to_string()));
            }
        }

        Ok(rows > 0)
    }

    /// VGET - Get embedding as f32 vector for an element (like vemb but returns Vec<f32>)
    #[cfg(feature = "vectors")]
    pub fn vget(&self, key: &str, element: &str) -> Result<Option<Vec<f32>>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        let embedding_bytes: Option<Vec<u8>> = conn
            .query_row(
                "SELECT embedding FROM vector_sets WHERE key_id = ? AND element = ? LIMIT 1",
                params![key_id, element],
                |row| row.get(0),
            )
            .optional()?;

        Ok(embedding_bytes.map(|bytes| Self::bytes_to_embedding(&bytes)))
    }

    /// VIDS - Get all element IDs in a vector set
    #[cfg(feature = "vectors")]
    pub fn vids(&self, key: &str) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let mut stmt = conn.prepare(
            "SELECT element FROM vector_sets WHERE key_id = ?",
        )?;

        let elements: Vec<String> = stmt
            .query_map(params![key_id], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(elements)
    }

    /// VEXISTS - Check if element exists in vector set
    #[cfg(feature = "vectors")]
    pub fn vexists(&self, key: &str, element: &str) -> Result<bool> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(false),
        };

        let exists: bool = conn
            .query_row(
                "SELECT 1 FROM vector_sets WHERE key_id = ? AND element = ? LIMIT 1",
                params![key_id, element],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);

        Ok(exists)
    }

    /// VRANDMEMBER - Get random element(s) from vector set
    /// Negative count means allow duplicates (like SRANDMEMBER)
    #[cfg(feature = "vectors")]
    pub fn vrandmember(&self, key: &str, count: Option<i64>) -> Result<Vec<String>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let raw_count = count.unwrap_or(1);
        let abs_count = raw_count.unsigned_abs() as i64;

        if raw_count >= 0 {
            // Positive: return up to count unique elements
            let mut stmt = conn.prepare(
                "SELECT element FROM vector_sets WHERE key_id = ?
                 ORDER BY RANDOM() LIMIT ?",
            )?;
            let elements: Vec<String> = stmt
                .query_map(params![key_id, abs_count], |row| row.get(0))?
                .filter_map(|r| r.ok())
                .collect();
            Ok(elements)
        } else {
            // Negative: return exactly |count| elements, allowing duplicates
            let all_elements: Vec<String> = conn
                .prepare("SELECT element FROM vector_sets WHERE key_id = ?")?
                .query_map(params![key_id], |row| row.get::<_, String>(0))?
                .filter_map(|r| r.ok())
                .collect();

            if all_elements.is_empty() {
                return Ok(vec![]);
            }

            let mut result = Vec::with_capacity(abs_count as usize);
            // Use random sampling with replacement
            let mut stmt = conn.prepare(
                "SELECT element FROM vector_sets WHERE key_id = ? ORDER BY RANDOM() LIMIT 1",
            )?;
            for _ in 0..abs_count {
                if let Ok(elem) = stmt.query_row(params![key_id], |row| row.get::<_, String>(0)) {
                    result.push(elem);
                }
            }
            Ok(result)
        }
    }

    /// VSIM - Vector similarity search with HNSW acceleration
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
        // Validate query vector upfront (before key lookup) for Values/Fp32Blob
        match &query {
            VectorInput::Values(v) if v.is_empty() => {
                return Err(KvError::Other("query vector cannot be empty".to_string()));
            }
            VectorInput::Fp32Blob(b) if b.is_empty() => {
                return Err(KvError::Other("query vector cannot be empty".to_string()));
            }
            _ => {}
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // WrongType check
        let _key_id = match self.get_vector_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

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

        // Try to get or load HNSW cache
        let cached = self.vector_cache_get_or_load(&conn, key)?;

        if let Some(cache_arc) = cached {
            // Check dimension mismatch
            let cache = cache_arc.read();
            if query_embedding.len() != cache.dimensions {
                return Err(KvError::Other(format!(
                    "query vector dimension mismatch: expected {}, got {}",
                    cache.dimensions,
                    query_embedding.len()
                )));
            }
            Ok(cache.search(&query_embedding, count as usize, with_scores, filter))
        } else {
            // No vectors for this key
            Ok(vec![])
        }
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
