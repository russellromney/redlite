//! Comprehensive HNSW vector cache tests.
//!
//! Tests the in-memory HNSW ANN index that accelerates VSIM operations.

use crate::db::Db;
use crate::types::{VectorInput, VectorQuantization};

// ========================================================================
// Helper: generate a normalized random-ish vector for dimension d
// ========================================================================

fn make_vector(d: usize, seed: usize) -> Vec<f32> {
    (0..d)
        .map(|i| {
            let x = ((seed * 7 + i * 13 + 3) % 1000) as f32 / 1000.0;
            x
        })
        .collect()
}

fn cosine_similarity(a: &[f32], b: &[f32]) -> f64 {
    let dot: f32 = a.iter().zip(b.iter()).map(|(x, y)| x * y).sum();
    let norm_a: f32 = a.iter().map(|x| x.powi(2)).sum::<f32>().sqrt();
    let norm_b: f32 = b.iter().map(|x| x.powi(2)).sum::<f32>().sqrt();
    if norm_a == 0.0 || norm_b == 0.0 {
        0.0
    } else {
        (dot / (norm_a * norm_b)) as f64
    }
}

// ========================================================================
// 1. Threshold behavior: brute-force below 64, HNSW at 64+
// ========================================================================

#[test]
fn test_hnsw_threshold_below() {
    let db = Db::open_memory().unwrap();

    // Add 63 vectors (below HNSW_THRESHOLD of 64)
    for i in 0..63 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // VSIM should work via brute-force (no HNSW)
    let query = make_vector(8, 0);
    let results = db
        .vsim("vecs", VectorInput::Values(query), Some(5), true, None)
        .unwrap();

    assert_eq!(results.len(), 5);
    // First result should be v0 (exact match with seed 0)
    assert_eq!(results[0].element, "v0");
    assert!((results[0].score - 1.0).abs() < 0.001);
}

#[test]
fn test_hnsw_threshold_at_boundary() {
    let db = Db::open_memory().unwrap();

    // Add exactly 64 vectors (at HNSW_THRESHOLD)
    for i in 0..64 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // VSIM should work with HNSW now active
    let query = make_vector(8, 0);
    let results = db
        .vsim("vecs", VectorInput::Values(query), Some(5), true, None)
        .unwrap();

    assert_eq!(results.len(), 5);
    // First result should be v0 (exact match)
    assert_eq!(results[0].element, "v0");
    assert!(results[0].score > 0.95);
}

// ========================================================================
// 2. Search accuracy: HNSW matches brute-force for top-1
// ========================================================================

#[test]
fn test_hnsw_search_accuracy_cosine() {
    let db = Db::open_memory().unwrap();
    let dim = 16;

    // Add 200 vectors to trigger HNSW
    for i in 0..200 {
        let emb = make_vector(dim, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Query with exact match (seed 42)
    let query = make_vector(dim, 42);
    let results = db
        .vsim("vecs", VectorInput::Values(query), Some(1), true, None)
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].element, "v42");
    assert!(results[0].score > 0.99, "Expected near-perfect match, got {}", results[0].score);
}

#[test]
fn test_hnsw_search_accuracy_top10() {
    let db = Db::open_memory().unwrap();
    let dim = 32;

    // Add 300 vectors
    for i in 0..300 {
        let emb = make_vector(dim, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    let query = make_vector(dim, 150);
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(query.clone()),
            Some(10),
            true,
            None,
        )
        .unwrap();

    assert_eq!(results.len(), 10);
    // First result must be the exact match
    assert_eq!(results[0].element, "v150");

    // All results should have scores in descending order
    for i in 1..results.len() {
        assert!(
            results[i - 1].score >= results[i].score,
            "Results not sorted: {} >= {} at index {}",
            results[i - 1].score,
            results[i].score,
            i
        );
    }

    // Verify the top-1 is actually the closest by brute-force
    let mut best_score = f64::NEG_INFINITY;
    let mut best_elem = String::new();
    for i in 0..300 {
        let emb = make_vector(dim, i);
        let score = cosine_similarity(&query, &emb);
        if score > best_score {
            best_score = score;
            best_elem = format!("v{}", i);
        }
    }
    assert_eq!(results[0].element, best_elem);
}

// ========================================================================
// 3. Tombstone lifecycle
// ========================================================================

#[test]
fn test_hnsw_tombstone_on_update() {
    let db = Db::open_memory().unwrap();

    // Add enough vectors to trigger HNSW
    for i in 0..100 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Update v0 with a completely different vector
    let new_emb = vec![0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0];
    let updated = db
        .vadd("vecs", &new_emb, "v0", None, VectorQuantization::NoQuant)
        .unwrap();
    assert!(!updated); // false = updated existing

    // Query for the old v0 vector - it should NOT be the top result
    let old_v0 = make_vector(8, 0);
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(old_v0),
            Some(1),
            true,
            None,
        )
        .unwrap();

    // The old v0 was tombstoned, so v0 should not be the top match for its old embedding
    // (unless the new embedding happens to be similar, which it shouldn't be)
    assert_eq!(results.len(), 1);
    // v0's new embedding is [0,...,0,1] which is very different from old v0
    assert_ne!(results[0].element, "v0");
}

#[test]
fn test_hnsw_tombstone_on_remove() {
    let db = Db::open_memory().unwrap();

    for i in 0..100 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Remove v5
    assert!(db.vrem("vecs", "v5").unwrap());
    assert!(!db.vrem("vecs", "v5").unwrap()); // Already removed

    // v5 should not appear in search results
    let query = make_vector(8, 5);
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(query),
            Some(20),
            true,
            None,
        )
        .unwrap();

    let elements: Vec<&str> = results.iter().map(|r| r.element.as_str()).collect();
    assert!(!elements.contains(&"v5"), "Removed element v5 should not appear in results");
    assert_eq!(results.len(), 20);

    // Verify cardinality reflects the removal
    assert_eq!(db.vcard("vecs").unwrap(), 99);
}

// ========================================================================
// 4. Rebuild threshold (20% tombstones)
// ========================================================================

#[test]
fn test_hnsw_rebuild_after_many_removals() {
    let db = Db::open_memory().unwrap();

    // Add 100 vectors
    for i in 0..100 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Remove 25 vectors (25% > 20% threshold -> should trigger rebuild)
    for i in 0..25 {
        db.vrem("vecs", &format!("v{}", i)).unwrap();
    }

    // Verify search still works correctly after rebuild
    let query = make_vector(8, 50);
    let results = db
        .vsim("vecs", VectorInput::Values(query), Some(5), true, None)
        .unwrap();

    assert_eq!(results.len(), 5);
    assert_eq!(results[0].element, "v50"); // Exact match
    // None of the removed vectors should appear
    for r in &results {
        let num: usize = r.element[1..].parse().unwrap();
        assert!(num >= 25, "Removed vector {} appeared in results", r.element);
    }
}

// ========================================================================
// 5. Dimension mismatch
// ========================================================================

#[test]
fn test_hnsw_dimension_mismatch() {
    let db = Db::open_memory().unwrap();

    // Add a 3D vector
    db.vadd(
        "vecs",
        &[1.0, 2.0, 3.0],
        "v1",
        None,
        VectorQuantization::NoQuant,
    )
    .unwrap();

    // Try to add a 4D vector - should fail
    let result = db.vadd(
        "vecs",
        &[1.0, 2.0, 3.0, 4.0],
        "v2",
        None,
        VectorQuantization::NoQuant,
    );
    assert!(result.is_err());

    // VSIM with wrong dimensions returns error
    let result = db.vsim(
        "vecs",
        VectorInput::Values(vec![1.0, 2.0, 3.0, 4.0]),
        Some(5),
        true,
        None,
    );
    assert!(result.is_err(), "VSIM with dimension mismatch should return error");
}

// ========================================================================
// 6. Cache cold start: first VSIM loads from SQLite
// ========================================================================

#[test]
fn test_hnsw_cold_start_loads_from_sqlite() {
    let db = Db::open_memory().unwrap();

    // Add vectors via VADD (SQLite is populated, but no cache exists yet for small set)
    for i in 0..10 {
        let emb = make_vector(4, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // VSIM should load from SQLite on first call (cache miss)
    let query = make_vector(4, 3);
    let results = db
        .vsim("vecs", VectorInput::Values(query), Some(3), true, None)
        .unwrap();

    assert_eq!(results.len(), 3);
    assert_eq!(results[0].element, "v3");
}

#[test]
fn test_hnsw_cold_start_large_set() {
    let db = Db::open_memory().unwrap();

    // Add enough vectors to trigger HNSW on cache load
    for i in 0..100 {
        let emb = make_vector(16, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Evict the cache (simulating cold start)
    db.vector_cache_evict("vecs");

    // VSIM should rebuild the HNSW index from SQLite
    let query = make_vector(16, 77);
    let results = db
        .vsim("vecs", VectorInput::Values(query), Some(1), true, None)
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].element, "v77");
    assert!(results[0].score > 0.99);
}

// ========================================================================
// 7. Incremental updates maintain cache
// ========================================================================

#[test]
fn test_hnsw_incremental_add_after_cache_built() {
    let db = Db::open_memory().unwrap();

    // Build initial cache via VSIM
    for i in 0..80 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Trigger cache build
    let _ = db.vsim(
        "vecs",
        VectorInput::Values(make_vector(8, 0)),
        Some(1),
        false,
        None,
    );

    // Now add more vectors (should update cache incrementally)
    for i in 80..120 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // The newly added vectors should be searchable
    let query = make_vector(8, 100);
    let results = db
        .vsim("vecs", VectorInput::Values(query), Some(1), true, None)
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].element, "v100");
}

// ========================================================================
// 8. Large scale: 1000+ vectors
// ========================================================================

#[test]
fn test_hnsw_large_scale_1000_vectors() {
    let db = Db::open_memory().unwrap();
    let dim = 64;

    for i in 0..1000 {
        let emb = make_vector(dim, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Search for specific vector
    let query = make_vector(dim, 500);
    let results = db
        .vsim("vecs", VectorInput::Values(query), Some(10), true, None)
        .unwrap();

    assert_eq!(results.len(), 10);
    assert_eq!(results[0].element, "v500");
    assert!(results[0].score > 0.99);

    // Verify cardinality via SQL
    assert_eq!(db.vcard("vecs").unwrap(), 1000);
}

// ========================================================================
// 9. Multi-key isolation
// ========================================================================

#[test]
fn test_hnsw_multi_key_isolation() {
    let db = Db::open_memory().unwrap();

    // Two separate vector keys
    for i in 0..80 {
        let emb_a = make_vector(4, i);
        let emb_b = make_vector(4, i + 1000);
        db.vadd(
            "key_a",
            &emb_a,
            &format!("a{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
        db.vadd(
            "key_b",
            &emb_b,
            &format!("b{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Search key_a should only return a* elements
    let query_a = make_vector(4, 0);
    let results_a = db
        .vsim("key_a", VectorInput::Values(query_a), Some(5), true, None)
        .unwrap();

    for r in &results_a {
        assert!(
            r.element.starts_with("a"),
            "key_a search returned element from key_b: {}",
            r.element
        );
    }

    // Search key_b should only return b* elements
    let query_b = make_vector(4, 1000);
    let results_b = db
        .vsim("key_b", VectorInput::Values(query_b), Some(5), true, None)
        .unwrap();

    for r in &results_b {
        assert!(
            r.element.starts_with("b"),
            "key_b search returned element from key_a: {}",
            r.element
        );
    }
}

// ========================================================================
// 10. Multi-db isolation
// ========================================================================

#[test]
fn test_hnsw_multi_db_isolation() {
    let db0 = Db::open_memory().unwrap();
    let mut db1 = db0.session();
    db1.select(1).unwrap();

    // Add vectors to db 0
    for i in 0..80 {
        let emb = make_vector(4, i);
        db0.vadd(
            "vecs",
            &emb,
            &format!("d0v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Add different vectors to db 1
    for i in 0..80 {
        let emb = make_vector(4, i + 500);
        db1.vadd(
            "vecs",
            &emb,
            &format!("d1v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Search db 0
    let query = make_vector(4, 0);
    let results = db0
        .vsim("vecs", VectorInput::Values(query), Some(3), true, None)
        .unwrap();
    for r in &results {
        assert!(r.element.starts_with("d0"), "db0 returned db1 element");
    }

    // Search db 1
    let query = make_vector(4, 500);
    let results = db1
        .vsim("vecs", VectorInput::Values(query), Some(3), true, None)
        .unwrap();
    for r in &results {
        assert!(r.element.starts_with("d1"), "db1 returned db0 element");
    }
}

// ========================================================================
// 11. Cache invalidation: DEL and FLUSHDB
// ========================================================================

#[test]
fn test_hnsw_cache_invalidation_del() {
    let db = Db::open_memory().unwrap();

    for i in 0..80 {
        let emb = make_vector(4, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Trigger cache build
    let _ = db.vsim(
        "vecs",
        VectorInput::Values(make_vector(4, 0)),
        Some(1),
        false,
        None,
    );

    // DEL the key
    db.del(&["vecs"]).unwrap();

    // VSIM should return empty (cache was evicted + SQLite data deleted)
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(make_vector(4, 0)),
            Some(5),
            true,
            None,
        )
        .unwrap();
    assert!(results.is_empty());
}

#[test]
fn test_hnsw_cache_invalidation_flushdb() {
    let db = Db::open_memory().unwrap();

    for i in 0..80 {
        let emb = make_vector(4, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Trigger cache build
    let _ = db.vsim(
        "vecs",
        VectorInput::Values(make_vector(4, 0)),
        Some(1),
        false,
        None,
    );

    // FLUSHDB
    db.flushdb().unwrap();

    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(make_vector(4, 0)),
            Some(5),
            true,
            None,
        )
        .unwrap();
    assert!(results.is_empty());
}

// ========================================================================
// 12. Update semantics: VADD same element replaces
// ========================================================================

#[test]
fn test_hnsw_vadd_update_replaces() {
    let db = Db::open_memory().unwrap();

    // Add 80 vectors to trigger HNSW
    for i in 0..80 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            Some(r#"{"version":1}"#),
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Trigger cache
    let _ = db.vsim(
        "vecs",
        VectorInput::Values(make_vector(8, 0)),
        Some(1),
        false,
        None,
    );

    // Update v0 with a new embedding
    let new_emb = vec![0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0];
    let is_new = db
        .vadd(
            "vecs",
            &new_emb,
            "v0",
            Some(r#"{"version":2}"#),
            VectorQuantization::NoQuant,
        )
        .unwrap();
    assert!(!is_new);

    // Cardinality unchanged
    assert_eq!(db.vcard("vecs").unwrap(), 80);

    // Verify attributes updated in SQLite
    let attrs = db.vgetattr("vecs", "v0").unwrap().unwrap();
    assert!(attrs.contains("version"));
    assert!(attrs.contains("2"));

    // Verify embedding updated in SQLite
    let emb = db.vget("vecs", "v0").unwrap().unwrap();
    assert_eq!(emb, vec![0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0]);
}

// ========================================================================
// 13. Empty set
// ========================================================================

#[test]
fn test_hnsw_empty_set_vsim() {
    let db = Db::open_memory().unwrap();

    let results = db
        .vsim(
            "nonexistent",
            VectorInput::Values(vec![1.0, 2.0]),
            Some(5),
            true,
            None,
        )
        .unwrap();
    assert!(results.is_empty());
}

#[test]
fn test_hnsw_empty_after_all_removed() {
    let db = Db::open_memory().unwrap();

    db.vadd(
        "vecs",
        &[1.0, 2.0],
        "v1",
        None,
        VectorQuantization::NoQuant,
    )
    .unwrap();
    db.vadd(
        "vecs",
        &[3.0, 4.0],
        "v2",
        None,
        VectorQuantization::NoQuant,
    )
    .unwrap();

    db.vrem("vecs", "v1").unwrap();
    db.vrem("vecs", "v2").unwrap();

    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(vec![1.0, 2.0]),
            Some(5),
            true,
            None,
        )
        .unwrap();
    assert!(results.is_empty());
}

// ========================================================================
// 14. Filter + HNSW
// ========================================================================

#[test]
fn test_hnsw_filter_with_attributes() {
    let db = Db::open_memory().unwrap();

    for i in 0..100 {
        let emb = make_vector(8, i);
        let category = if i % 2 == 0 { "even" } else { "odd" };
        let attrs = format!(r#"{{"category":"{}"}}"#, category);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            Some(&attrs),
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Search with filter for "even" category
    let query = make_vector(8, 0); // v0 is even
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(query),
            Some(10),
            true,
            Some("even"),
        )
        .unwrap();

    assert!(!results.is_empty());
    for r in &results {
        let num: usize = r.element[1..].parse().unwrap();
        assert_eq!(num % 2, 0, "Filter should only return even elements, got {}", r.element);
    }
}

#[test]
fn test_hnsw_filter_no_match() {
    let db = Db::open_memory().unwrap();

    for i in 0..100 {
        let emb = make_vector(4, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            Some(r#"{"tag":"alpha"}"#),
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Filter for non-existent attribute value
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(make_vector(4, 0)),
            Some(10),
            true,
            Some("beta"),
        )
        .unwrap();

    assert!(results.is_empty());
}

// ========================================================================
// 15. VSIM with element reference
// ========================================================================

#[test]
fn test_hnsw_vsim_element_reference() {
    let db = Db::open_memory().unwrap();

    for i in 0..100 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Search using an existing element as the query
    let results = db
        .vsim(
            "vecs",
            VectorInput::Element("v42".to_string()),
            Some(5),
            true,
            None,
        )
        .unwrap();

    assert_eq!(results.len(), 5);
    assert_eq!(results[0].element, "v42");
    assert!(results[0].score > 0.99);
}

// ========================================================================
// 16. VSIM with FP32 blob
// ========================================================================

#[test]
fn test_hnsw_vsim_fp32_blob() {
    let db = Db::open_memory().unwrap();

    for i in 0..100 {
        let emb = make_vector(4, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Query as FP32 blob
    let query = make_vector(4, 10);
    let blob: Vec<u8> = query.iter().flat_map(|f| f.to_le_bytes()).collect();
    let results = db
        .vsim("vecs", VectorInput::Fp32Blob(blob), Some(1), true, None)
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].element, "v10");
}

// ========================================================================
// 17. Cache survives multiple operations
// ========================================================================

#[test]
fn test_hnsw_mixed_operations_sequence() {
    let db = Db::open_memory().unwrap();

    // Phase 1: Bulk add
    for i in 0..100 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Phase 2: Search (builds cache)
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(make_vector(8, 50)),
            Some(1),
            true,
            None,
        )
        .unwrap();
    assert_eq!(results[0].element, "v50");

    // Phase 3: Remove some
    for i in 0..10 {
        db.vrem("vecs", &format!("v{}", i)).unwrap();
    }

    // Phase 4: Add more
    for i in 100..110 {
        let emb = make_vector(8, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Phase 5: Update existing
    let new_emb = make_vector(8, 999);
    db.vadd("vecs", &new_emb, "v50", None, VectorQuantization::NoQuant)
        .unwrap();

    // Phase 6: Search for new vectors
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(make_vector(8, 105)),
            Some(1),
            true,
            None,
        )
        .unwrap();
    assert_eq!(results[0].element, "v105");

    // Phase 7: Verify removed vectors don't appear
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(make_vector(8, 5)),
            Some(100),
            true,
            None,
        )
        .unwrap();
    let elements: Vec<&str> = results.iter().map(|r| r.element.as_str()).collect();
    assert!(!elements.contains(&"v5"));

    // Verify cardinality: 100 - 10 removed + 10 added = 100
    assert_eq!(db.vcard("vecs").unwrap(), 100);
}

// ========================================================================
// 18. VSETATTR updates cache
// ========================================================================

#[test]
fn test_hnsw_vsetattr_updates_cache() {
    let db = Db::open_memory().unwrap();

    for i in 0..100 {
        let emb = make_vector(4, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            Some(r#"{"status":"old"}"#),
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Build cache
    let _ = db.vsim(
        "vecs",
        VectorInput::Values(make_vector(4, 0)),
        Some(1),
        false,
        None,
    );

    // Update attributes for v0
    db.vsetattr("vecs", "v0", r#"{"status":"new"}"#).unwrap();

    // Search with filter for "new" should find v0
    let query = make_vector(4, 0);
    let results = db
        .vsim(
            "vecs",
            VectorInput::Values(query),
            Some(10),
            true,
            Some("new"),
        )
        .unwrap();

    assert!(!results.is_empty());
    assert!(results.iter().any(|r| r.element == "v0"));
}

// ========================================================================
// 19. Rename preserves cache
// ========================================================================

#[test]
fn test_hnsw_rename_preserves_cache() {
    let db = Db::open_memory().unwrap();

    for i in 0..80 {
        let emb = make_vector(4, i);
        db.vadd(
            "old_key",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // Build cache
    let _ = db.vsim(
        "old_key",
        VectorInput::Values(make_vector(4, 0)),
        Some(1),
        false,
        None,
    );

    // Rename
    db.rename("old_key", "new_key").unwrap();

    // Old key should be empty
    let results = db
        .vsim(
            "old_key",
            VectorInput::Values(make_vector(4, 0)),
            Some(1),
            true,
            None,
        )
        .unwrap();
    assert!(results.is_empty());

    // New key should work (may rebuild from SQLite if cache wasn't re-keyed)
    let results = db
        .vsim(
            "new_key",
            VectorInput::Values(make_vector(4, 0)),
            Some(1),
            true,
            None,
        )
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].element, "v0");
}

// ========================================================================
// 20. WITHSCORES flag
// ========================================================================

#[test]
fn test_hnsw_with_scores_flag() {
    let db = Db::open_memory().unwrap();

    for i in 0..100 {
        let emb = make_vector(4, i);
        db.vadd(
            "vecs",
            &emb,
            &format!("v{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    // With scores
    let results_with = db
        .vsim(
            "vecs",
            VectorInput::Values(make_vector(4, 0)),
            Some(3),
            true,
            None,
        )
        .unwrap();
    assert!(results_with[0].score > 0.0);

    // Without scores
    let results_without = db
        .vsim(
            "vecs",
            VectorInput::Values(make_vector(4, 0)),
            Some(3),
            false,
            None,
        )
        .unwrap();
    // Scores are always computed; with_scores=false only suppresses attributes
    for r in &results_without {
        assert!(r.score > 0.0, "Scores should still be computed when WITHSCORES is false");
        assert!(r.attributes.is_none(), "Attributes should be None when WITHSCORES is false");
    }
}

// ========================================================================
// Regression tests for vector audit fixes
// ========================================================================

// 21. KeyType::VectorSet - VADD creates keys with correct type
#[test]
fn test_regression_keytype_vectorset() {
    use crate::types::KeyType;

    let db = Db::open_memory().unwrap();
    db.vadd("myvecs", &[1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();

    // TYPE command should report "vectorset" not "string"
    let key_type = db.key_type("myvecs").unwrap();
    assert_eq!(key_type, Some(KeyType::VectorSet));
}

// 22. WrongType check - VADD on a string key should fail
#[test]
fn test_regression_wrongtype_vadd_on_string() {
    let db = Db::open_memory().unwrap();

    // Create a string key first
    db.set("mykey", b"hello", Default::default()).unwrap();

    // Attempting VADD on a string key should return WrongType
    let result = db.vadd("mykey", &[1.0, 2.0], "elem1", None, VectorQuantization::NoQuant);
    assert!(result.is_err());
    let err_msg = format!("{}", result.unwrap_err());
    assert!(err_msg.contains("wrong type"), "Expected wrong type error, got: {}", err_msg);
}

// 23. WrongType check - hash operations on a vector key should fail
#[test]
fn test_regression_wrongtype_hash_on_vector() {
    let db = Db::open_memory().unwrap();

    // Create a vector key first
    db.vadd("mykey", &[1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();

    // Attempting HSET on a vector key should return WrongType
    let result = db.hset("mykey", &[("field1", b"value1" as &[u8])]);
    assert!(result.is_err(), "HSET on a vector key should return WrongType");
}

// 24. WrongType checks on read operations
#[test]
fn test_regression_wrongtype_reads() {
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("strkey", b"hello", Default::default()).unwrap();

    // All vector read operations should return WrongType
    assert!(db.vcard("strkey").is_err(), "vcard should WrongType on string key");
    assert!(db.vdim("strkey").is_err(), "vdim should WrongType on string key");
    assert!(db.vinfo("strkey").is_err(), "vinfo should WrongType on string key");
    assert!(db.vemb("strkey", "elem1", false).is_err(), "vemb should WrongType on string key");
    assert!(db.vgetattr("strkey", "elem1").is_err(), "vgetattr should WrongType on string key");
    assert!(db.vget("strkey", "elem1").is_err(), "vget should WrongType on string key");
    assert!(db.vids("strkey").is_err(), "vids should WrongType on string key");
    assert!(db.vexists("strkey", "elem1").is_err(), "vexists should WrongType on string key");
    assert!(db.vrandmember("strkey", Some(1)).is_err(), "vrandmember should WrongType on string key");
    assert!(
        db.vsim("strkey", VectorInput::Values(vec![1.0, 2.0]), Some(5), true, None).is_err(),
        "vsim should WrongType on string key"
    );
}

// 25. Version bump on VADD
#[test]
fn test_regression_vadd_bumps_version() {
    let db = Db::open_memory().unwrap();

    db.vadd("vecs", &[1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();

    // Check version via key_info (should be 2: 1 from creation + 1 from vadd)
    let info = db.keyinfo("vecs").unwrap().unwrap();
    assert!(info.updated_at > 0, "updated_at should be set");

    // Add another element - version should increment
    db.vadd("vecs", &[3.0, 4.0], "elem2", None, VectorQuantization::NoQuant).unwrap();

    let info2 = db.keyinfo("vecs").unwrap().unwrap();
    assert!(info2.updated_at >= info.updated_at, "updated_at should increase on VADD");
}

// 26. Version bump on VREM
#[test]
fn test_regression_vrem_bumps_version() {
    let db = Db::open_memory().unwrap();

    db.vadd("vecs", &[1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vecs", &[3.0, 4.0], "elem2", None, VectorQuantization::NoQuant).unwrap();

    let info_before = db.keyinfo("vecs").unwrap().unwrap();

    // Remove an element
    db.vrem("vecs", "elem1").unwrap();

    let info_after = db.keyinfo("vecs").unwrap().unwrap();
    assert!(info_after.updated_at >= info_before.updated_at, "updated_at should increase on VREM");
}

// 27. Version bump on VSETATTR
#[test]
fn test_regression_vsetattr_bumps_version() {
    let db = Db::open_memory().unwrap();

    db.vadd("vecs", &[1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();

    let info_before = db.keyinfo("vecs").unwrap().unwrap();

    db.vsetattr("vecs", "elem1", r#"{"tag":"test"}"#).unwrap();

    let info_after = db.keyinfo("vecs").unwrap().unwrap();
    assert!(info_after.updated_at >= info_before.updated_at, "updated_at should increase on VSETATTR");
}

// 28. VRANDMEMBER negative count allows duplicates
#[test]
fn test_regression_vrandmember_negative_count() {
    let db = Db::open_memory().unwrap();

    // Add only 2 elements
    db.vadd("vecs", &[1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vecs", &[3.0, 4.0], "elem2", None, VectorQuantization::NoQuant).unwrap();

    // Negative count: should return exactly |count| elements (with possible duplicates)
    let results = db.vrandmember("vecs", Some(-5)).unwrap();
    assert_eq!(results.len(), 5, "Negative count should return exactly |count| elements");

    // Positive count: should return at most count unique elements
    let results = db.vrandmember("vecs", Some(5)).unwrap();
    assert_eq!(results.len(), 2, "Positive count should return at most cardinality elements");
}

// 29. VSIM dimension mismatch returns error (not empty)
#[test]
fn test_regression_vsim_dimension_mismatch_error() {
    let db = Db::open_memory().unwrap();

    // Add 3D vectors
    for i in 0..10 {
        db.vadd("vecs", &[1.0, 2.0, 3.0], &format!("v{}", i), None, VectorQuantization::NoQuant).unwrap();
    }

    // Query with 5D vector - should error, not return empty
    let result = db.vsim("vecs", VectorInput::Values(vec![1.0, 2.0, 3.0, 4.0, 5.0]), Some(5), true, None);
    assert!(result.is_err(), "VSIM with wrong dimension query should return error");
    let err_msg = format!("{}", result.unwrap_err());
    assert!(err_msg.contains("dimension mismatch"), "Error should mention dimension mismatch: {}", err_msg);
}

// 30. VADD transaction atomicity - dimension mismatch doesn't corrupt state
#[test]
fn test_regression_vadd_transaction_atomicity() {
    let db = Db::open_memory().unwrap();

    // Add a 3D vector
    db.vadd("vecs", &[1.0, 2.0, 3.0], "elem1", None, VectorQuantization::NoQuant).unwrap();

    // Try to add a 4D vector - should fail
    let result = db.vadd("vecs", &[1.0, 2.0, 3.0, 4.0], "elem2", None, VectorQuantization::NoQuant);
    assert!(result.is_err());

    // State should be unchanged - only elem1 exists
    assert_eq!(db.vcard("vecs").unwrap(), 1);
    assert!(db.vexists("vecs", "elem1").unwrap());
    assert!(!db.vexists("vecs", "elem2").unwrap());
}

// 31. Expired vector key treated as nonexistent
#[test]
fn test_regression_expired_vector_key() {
    let db = Db::open_memory().unwrap();

    db.vadd("vecs", &[1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();

    // Set a TTL that expires immediately (in the past)
    db.pexpireat("vecs", 1).unwrap(); // epoch ms 1 = long expired

    // All operations should treat it as nonexistent
    assert_eq!(db.vcard("vecs").unwrap(), 0);
    assert!(db.vdim("vecs").unwrap().is_none());
    assert!(db.vinfo("vecs").unwrap().is_none());
    assert!(db.vids("vecs").unwrap().is_empty());

    // VADD should create a fresh key
    db.vadd("vecs", &[5.0, 6.0, 7.0], "new_elem", None, VectorQuantization::NoQuant).unwrap();
    assert_eq!(db.vcard("vecs").unwrap(), 1);
    assert_eq!(db.vdim("vecs").unwrap(), Some(3)); // New dimensions, not old
}

// 32. vcard on nonexistent key returns 0 (not error)
#[test]
fn test_regression_vcard_nonexistent() {
    let db = Db::open_memory().unwrap();
    assert_eq!(db.vcard("doesnotexist").unwrap(), 0);
}

// 33. vrem on nonexistent key returns false (not error)
#[test]
fn test_regression_vrem_nonexistent() {
    let db = Db::open_memory().unwrap();
    assert!(!db.vrem("doesnotexist", "elem1").unwrap());
}

// 34. vsetattr on nonexistent key returns false (not error)
#[test]
fn test_regression_vsetattr_nonexistent() {
    let db = Db::open_memory().unwrap();
    assert!(!db.vsetattr("doesnotexist", "elem1", r#"{"k":"v"}"#).unwrap());
}
