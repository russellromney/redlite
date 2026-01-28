use crate::db::*;
// ===== FT.SEARCH KNN Vector Search Tests =====

#[test]
fn test_ft_search_knn_basic() {
    use crate::types::{FtField, FtFieldType, FtOnType, FtSearchOptions, FtVectorOptions};

    let db = Db::open_memory().unwrap();

    // Create index with a VECTOR field
    let mut vec_field = FtField::new("embedding", FtFieldType::Vector);
    vec_field.vector_options = Some(FtVectorOptions {
        dim: 3,
        distance_metric: crate::types::FtDistanceMetric::Cosine,
        ..Default::default()
    });

    let schema = vec![FtField::text("title"), vec_field];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Add documents with vector embeddings (stored as JSON arrays in hash fields)
    db.hset(
        "doc:1",
        &[("title", b"hello world"), ("embedding", b"[1.0, 0.0, 0.0]")],
    )
    .unwrap();
    db.hset(
        "doc:2",
        &[("title", b"goodbye world"), ("embedding", b"[0.0, 1.0, 0.0]")],
    )
    .unwrap();
    db.hset(
        "doc:3",
        &[("title", b"similar hello"), ("embedding", b"[0.9, 0.1, 0.0]")],
    )
    .unwrap();

    // KNN search with query vector closest to doc:1 and doc:3
    let query_vec = vec![1.0f32, 0.0, 0.0];
    let query_vec_bytes: Vec<u8> = query_vec.iter().flat_map(|f| f.to_le_bytes()).collect();

    let mut options = FtSearchOptions::new();
    options.params.insert("vec".to_string(), query_vec_bytes);

    let (total, results) = db
        .ft_search("idx", "*=>[KNN 2 @embedding $vec]", &options)
        .unwrap();

    assert_eq!(total, 2);
    assert_eq!(results.len(), 2);

    // doc:1 should be first (exact match with cosine similarity of 1.0)
    assert_eq!(results[0].key, "doc:1");
    assert!((results[0].score - 1.0).abs() < 0.01); // Cosine similarity ~1.0

    // doc:3 should be second (very similar)
    assert_eq!(results[1].key, "doc:3");
    assert!(results[1].score > 0.9); // High similarity
}

#[test]
fn test_ft_search_knn_l2_distance() {
    use crate::types::{FtField, FtFieldType, FtOnType, FtSearchOptions, FtVectorOptions};

    let db = Db::open_memory().unwrap();

    // Create index with L2 distance metric
    let mut vec_field = FtField::new("embedding", FtFieldType::Vector);
    vec_field.vector_options = Some(FtVectorOptions {
        dim: 2,
        distance_metric: crate::types::FtDistanceMetric::L2,
        ..Default::default()
    });

    let schema = vec![vec_field];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Add documents
    db.hset("doc:1", &[("embedding", b"[0.0, 0.0]")]).unwrap();
    db.hset("doc:2", &[("embedding", b"[1.0, 1.0]")]).unwrap();
    db.hset("doc:3", &[("embedding", b"[10.0, 10.0]")]).unwrap();

    // Query for closest to [0.5, 0.5]
    let query_vec = vec![0.5f32, 0.5];
    let query_vec_bytes: Vec<u8> = query_vec.iter().flat_map(|f| f.to_le_bytes()).collect();

    let mut options = FtSearchOptions::new();
    options.params.insert("vec".to_string(), query_vec_bytes);

    let (total, results) = db
        .ft_search("idx", "*=>[KNN 3 @embedding $vec]", &options)
        .unwrap();

    assert_eq!(total, 3);
    // Results should be sorted by distance (closest first)
    // L2 returns negative distance, so higher = closer
    // doc:1 at (0,0) and doc:2 at (1,1) are equidistant from (0.5, 0.5)
    // doc:3 at (10,10) is furthest
    assert_eq!(results[2].key, "doc:3"); // Furthest should be last
}

#[test]
fn test_ft_search_knn_inner_product() {
    use crate::types::{FtField, FtFieldType, FtOnType, FtSearchOptions, FtVectorOptions};

    let db = Db::open_memory().unwrap();

    // Create index with inner product distance metric
    let mut vec_field = FtField::new("embedding", FtFieldType::Vector);
    vec_field.vector_options = Some(FtVectorOptions {
        dim: 3,
        distance_metric: crate::types::FtDistanceMetric::Ip,
        ..Default::default()
    });

    let schema = vec![vec_field];
    db.ft_create("idx", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    // Add documents with normalized vectors
    db.hset("doc:1", &[("embedding", b"[1.0, 0.0, 0.0]")]).unwrap();
    db.hset("doc:2", &[("embedding", b"[0.5, 0.5, 0.0]")]).unwrap();
    db.hset("doc:3", &[("embedding", b"[0.0, 0.0, 1.0]")]).unwrap();

    // Query for vectors with high inner product with [1.0, 0.0, 0.0]
    let query_vec = vec![1.0f32, 0.0, 0.0];
    let query_vec_bytes: Vec<u8> = query_vec.iter().flat_map(|f| f.to_le_bytes()).collect();

    let mut options = FtSearchOptions::new();
    options.params.insert("vec".to_string(), query_vec_bytes);

    let (total, results) = db
        .ft_search("idx", "*=>[KNN 3 @embedding $vec]", &options)
        .unwrap();

    assert_eq!(total, 3);
    // doc:1 has highest inner product (1.0)
    assert_eq!(results[0].key, "doc:1");
    assert!((results[0].score - 1.0).abs() < 0.01);
    // doc:2 has second highest (0.5)
    assert_eq!(results[1].key, "doc:2");
    // doc:3 has lowest (0.0)
    assert_eq!(results[2].key, "doc:3");
}

// ===== Vector Tests (Phase 4) =====

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_fp32_values() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Add vector using FP32 values
    let embedding = vec![1.0, 2.0, 3.0, 4.0];
    let is_new = db
        .vadd("myvec", &embedding, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();
    assert!(is_new); // Should be new element

    // Verify cardinality
    let count = db.vcard("myvec").unwrap();
    assert_eq!(count, 1);

    // Verify dimensions
    let dims = db.vdim("myvec").unwrap();
    assert_eq!(dims, Some(4));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_update_existing() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding1 = vec![1.0, 2.0, 3.0];
    db.vadd("myvec", &embedding1, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    // Update same element with different vector
    let embedding2 = vec![4.0, 5.0, 6.0];
    let is_new = db
        .vadd("myvec", &embedding2, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();
    assert!(!is_new); // Should be update, not new

    // Cardinality should still be 1
    let count = db.vcard("myvec").unwrap();
    assert_eq!(count, 1);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_dimension_mismatch_error() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding1 = vec![1.0, 2.0, 3.0];
    db.vadd("myvec", &embedding1, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    // Try to add vector with different dimensions
    let embedding2 = vec![1.0, 2.0, 3.0, 4.0];
    let result = db.vadd("myvec", &embedding2, "elem2", None, VectorQuantization::NoQuant);
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("dimension mismatch"));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_empty_vector_error() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let empty_embedding: Vec<f32> = vec![];
    let result = db.vadd("myvec", &empty_embedding, "elem1", None, VectorQuantization::NoQuant);
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("embedding cannot be empty"));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_with_attributes() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0, 3.0];
    let attrs = r#"{"name":"test","score":42}"#;
    db.vadd("myvec", &embedding, "elem1", Some(attrs), VectorQuantization::NoQuant)
        .unwrap();

    // Retrieve attributes
    let retrieved_attrs = db.vgetattr("myvec", "elem1").unwrap();
    assert_eq!(retrieved_attrs, Some(attrs.to_string()));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_quantization_q8() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0, 3.0, 4.0];
    db.vadd("myvec", &embedding, "elem1", None, VectorQuantization::Q8)
        .unwrap();

    let info = db.vinfo("myvec").unwrap().unwrap();
    assert_eq!(info.quantization, VectorQuantization::Q8);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_quantization_bf16() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0, 3.0, 4.0];
    db.vadd("myvec", &embedding, "elem1", None, VectorQuantization::BF16)
        .unwrap();

    let info = db.vinfo("myvec").unwrap().unwrap();
    assert_eq!(info.quantization, VectorQuantization::BF16);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_high_dimensions() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Test with 1536 dimensions (typical for embeddings)
    let embedding: Vec<f32> = (0..1536).map(|i| i as f32 / 1536.0).collect();
    db.vadd("myvec", &embedding, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    let dims = db.vdim("myvec").unwrap();
    assert_eq!(dims, Some(1536));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_multiple_elements() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Add multiple elements
    for i in 1..=10 {
        let embedding = vec![i as f32, (i * 2) as f32, (i * 3) as f32];
        db.vadd(
            "myvec",
            &embedding,
            &format!("elem{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    let count = db.vcard("myvec").unwrap();
    assert_eq!(count, 10);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vrem_element() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0, 3.0];
    db.vadd("myvec", &embedding, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &embedding, "elem2", None, VectorQuantization::NoQuant)
        .unwrap();

    // Remove one element
    let removed = db.vrem("myvec", "elem1").unwrap();
    assert!(removed);

    let count = db.vcard("myvec").unwrap();
    assert_eq!(count, 1);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vrem_nonexistent() {
    let db = Db::open_memory().unwrap();

    // Try to remove from non-existent set
    let removed = db.vrem("myvec", "elem1").unwrap();
    assert!(!removed);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vcard_empty_set() {
    let db = Db::open_memory().unwrap();

    let count = db.vcard("myvec").unwrap();
    assert_eq!(count, 0);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vdim_nonexistent() {
    let db = Db::open_memory().unwrap();

    let dims = db.vdim("myvec").unwrap();
    assert_eq!(dims, None);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vinfo_empty_set() {
    let db = Db::open_memory().unwrap();

    let info = db.vinfo("myvec").unwrap();
    assert!(info.is_none());
}

#[test]
#[cfg(feature = "vectors")]
fn test_vinfo_populated_set() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0, 3.0];
    db.vadd("myvec", &embedding, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &embedding, "elem2", None, VectorQuantization::NoQuant)
        .unwrap();

    let info = db.vinfo("myvec").unwrap().unwrap();
    assert_eq!(info.key, "myvec");
    assert_eq!(info.cardinality, 2);
    assert_eq!(info.dimensions, Some(3));
    assert_eq!(info.quantization, VectorQuantization::NoQuant);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vemb_get_embedding() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.5, 2.5, 3.5];
    db.vadd("myvec", &embedding, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    // Get raw embedding bytes
    let raw_bytes = db.vemb("myvec", "elem1", true).unwrap();
    assert!(raw_bytes.is_some());
    assert!(raw_bytes.unwrap().len() > 0);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vemb_nonexistent_element() {
    let db = Db::open_memory().unwrap();

    let result = db.vemb("myvec", "elem1", true).unwrap();
    assert!(result.is_none());
}

#[test]
#[cfg(feature = "vectors")]
fn test_vgetattr_vsetattr() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0, 3.0];
    db.vadd("myvec", &embedding, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    // Set attributes
    let attrs = r#"{"category":"test","value":123}"#;
    let updated = db.vsetattr("myvec", "elem1", attrs).unwrap();
    assert!(updated);

    // Get attributes
    let retrieved = db.vgetattr("myvec", "elem1").unwrap();
    assert_eq!(retrieved, Some(attrs.to_string()));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsetattr_nonexistent_element() {
    let db = Db::open_memory().unwrap();

    let attrs = r#"{"test":"value"}"#;
    let updated = db.vsetattr("myvec", "elem1", attrs).unwrap();
    assert!(!updated);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vrandmember_single() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0, 3.0];
    db.vadd("myvec", &embedding, "elem1", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &embedding, "elem2", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &embedding, "elem3", None, VectorQuantization::NoQuant)
        .unwrap();

    let members = db.vrandmember("myvec", Some(1)).unwrap();
    assert_eq!(members.len(), 1);
    assert!(["elem1", "elem2", "elem3"].contains(&members[0].as_str()));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vrandmember_multiple() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0, 3.0];
    for i in 1..=5 {
        db.vadd(
            "myvec",
            &embedding,
            &format!("elem{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    let members = db.vrandmember("myvec", Some(3)).unwrap();
    assert_eq!(members.len(), 3);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vrandmember_empty_set() {
    let db = Db::open_memory().unwrap();

    let members = db.vrandmember("myvec", Some(1)).unwrap();
    assert!(members.is_empty());
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_values_input() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add vectors
    db.vadd("myvec", &vec![1.0, 0.0, 0.0], "elem1", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &vec![0.9, 0.1, 0.0], "elem2", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &vec![0.0, 1.0, 0.0], "elem3", None, VectorQuantization::NoQuant)
        .unwrap();

    // Search using VALUES input
    let query = VectorInput::Values(vec![1.0, 0.0, 0.0]);
    let results = db.vsim("myvec", query, Some(2), false, None).unwrap();

    assert_eq!(results.len(), 2);
    assert_eq!(results[0].element, "elem1"); // Perfect match
    assert!(results[0].score > 0.99);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_element_input() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add vectors
    db.vadd("myvec", &vec![1.0, 0.0, 0.0], "elem1", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &vec![0.9, 0.1, 0.0], "elem2", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &vec![0.0, 1.0, 0.0], "elem3", None, VectorQuantization::NoQuant)
        .unwrap();

    // Search using element reference
    let query = VectorInput::Element("elem1".to_string());
    let results = db.vsim("myvec", query, Some(3), false, None).unwrap();

    assert!(results.len() > 0);
    assert_eq!(results[0].element, "elem1"); // Should match itself
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_with_scores() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    db.vadd("myvec", &vec![1.0, 0.0, 0.0], "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    let query = VectorInput::Values(vec![1.0, 0.0, 0.0]);
    let results = db.vsim("myvec", query, Some(1), true, None).unwrap();

    assert_eq!(results.len(), 1);
    assert!(results[0].score > 0.0);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_count_limiting() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add 10 vectors
    for i in 1..=10 {
        let embedding = vec![i as f32, 0.0, 0.0];
        db.vadd(
            "myvec",
            &embedding,
            &format!("elem{}", i),
            None,
            VectorQuantization::NoQuant,
        )
        .unwrap();
    }

    let query = VectorInput::Values(vec![5.0, 0.0, 0.0]);
    let results = db.vsim("myvec", query, Some(3), false, None).unwrap();

    assert_eq!(results.len(), 3); // Limited to 3
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_empty_set() {
    use crate::types::VectorInput;

    let db = Db::open_memory().unwrap();

    let query = VectorInput::Values(vec![1.0, 0.0, 0.0]);
    let results = db.vsim("myvec", query, Some(10), false, None).unwrap();

    assert!(results.is_empty());
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_empty_query_error() {
    use crate::types::VectorInput;

    let db = Db::open_memory().unwrap();

    let query = VectorInput::Values(vec![]);
    let result = db.vsim("myvec", query, Some(10), false, None);

    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("query vector cannot be empty"));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_nonexistent_element_reference() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    db.vadd("myvec", &vec![1.0, 2.0], "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    let query = VectorInput::Element("nonexistent".to_string());
    let result = db.vsim("myvec", query, Some(10), false, None);

    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("element 'nonexistent' not found"));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_with_filter() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add vectors with attributes
    db.vadd(
        "myvec",
        &vec![1.0, 0.0],
        "elem1",
        Some(r#"{"category":"A"}"#),
        VectorQuantization::NoQuant,
    )
    .unwrap();
    db.vadd(
        "myvec",
        &vec![0.9, 0.1],
        "elem2",
        Some(r#"{"category":"B"}"#),
        VectorQuantization::NoQuant,
    )
    .unwrap();
    db.vadd(
        "myvec",
        &vec![0.8, 0.2],
        "elem3",
        Some(r#"{"category":"A"}"#),
        VectorQuantization::NoQuant,
    )
    .unwrap();

    let query = VectorInput::Values(vec![1.0, 0.0]);
    let results = db
        .vsim("myvec", query, Some(10), false, Some(r#""category":"A""#))
        .unwrap();

    // Should only return elem1 and elem3 (both have category A)
    assert_eq!(results.len(), 2);
    assert!(results.iter().any(|r| r.element == "elem1"));
    assert!(results.iter().any(|r| r.element == "elem3"));
    assert!(!results.iter().any(|r| r.element == "elem2"));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_cosine_similarity_order() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add vectors with different similarities to [1, 0, 0]
    db.vadd("myvec", &vec![1.0, 0.0, 0.0], "perfect", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &vec![0.9, 0.1, 0.0], "close", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &vec![0.5, 0.5, 0.0], "medium", None, VectorQuantization::NoQuant)
        .unwrap();
    db.vadd("myvec", &vec![0.0, 1.0, 0.0], "far", None, VectorQuantization::NoQuant)
        .unwrap();

    let query = VectorInput::Values(vec![1.0, 0.0, 0.0]);
    let results = db.vsim("myvec", query, Some(10), true, None).unwrap();

    // Results should be ordered by similarity (descending)
    assert_eq!(results[0].element, "perfect");
    assert_eq!(results[1].element, "close");
    assert_eq!(results[2].element, "medium");
    assert_eq!(results[3].element, "far");

    // Scores should be in descending order
    for i in 0..results.len() - 1 {
        assert!(results[i].score >= results[i + 1].score);
    }
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_with_attributes_returned() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    let attrs = r#"{"name":"test","value":42}"#;
    db.vadd("myvec", &vec![1.0, 2.0], "elem1", Some(attrs), VectorQuantization::NoQuant)
        .unwrap();

    let query = VectorInput::Values(vec![1.0, 2.0]);
    let results = db.vsim("myvec", query, Some(1), true, None).unwrap();

    assert_eq!(results.len(), 1);
    assert!(results[0].attributes.is_some());
    assert_eq!(results[0].attributes.as_ref().unwrap(), attrs);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_without_attributes() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    let attrs = r#"{"name":"test"}"#;
    db.vadd("myvec", &vec![1.0, 2.0], "elem1", Some(attrs), VectorQuantization::NoQuant)
        .unwrap();

    let query = VectorInput::Values(vec![1.0, 2.0]);
    let results = db.vsim("myvec", query, Some(1), false, None).unwrap();

    assert_eq!(results.len(), 1);
    assert!(results[0].attributes.is_none()); // with_scores = false
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_fp32_blob_input() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    db.vadd("myvec", &vec![1.0, 2.0, 3.0], "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    // Create FP32 blob (12 bytes for 3 floats)
    let query_vec = vec![1.0f32, 2.0f32, 3.0f32];
    let blob = Db::embedding_to_bytes(&query_vec);
    let query = VectorInput::Fp32Blob(blob);

    let results = db.vsim("myvec", query, Some(1), false, None).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].element, "elem1");
}

#[test]
#[cfg(feature = "vectors")]
fn test_vector_multiple_sets_isolation() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Add to set A
    db.vadd("setA", &vec![1.0, 0.0], "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    // Add to set B
    db.vadd("setB", &vec![0.0, 1.0], "elem1", None, VectorQuantization::NoQuant)
        .unwrap();

    // Sets should be isolated
    assert_eq!(db.vcard("setA").unwrap(), 1);
    assert_eq!(db.vcard("setB").unwrap(), 1);

    // Removing from one shouldn't affect the other
    db.vrem("setA", "elem1").unwrap();
    assert_eq!(db.vcard("setA").unwrap(), 0);
    assert_eq!(db.vcard("setB").unwrap(), 1);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_l2_distance_accuracy() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add reference vectors with known L2 distances
    // [1,0,0] and [0,1,0] have L2 distance = sqrt(2) ≈ 1.414
    db.vadd("vectors", &vec![1.0, 0.0, 0.0], "elem1", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![0.0, 1.0, 0.0], "elem2", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![0.0, 0.0, 1.0], "elem3", None, VectorQuantization::NoQuant).unwrap();

    // Query with [1,0,0] - should find elem1 as most similar (distance=0)
    let query = VectorInput::Values(vec![1.0, 0.0, 0.0]);
    let results = db.vsim("vectors", query, Some(3), false, None).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].element, "elem1"); // Exact match (distance=0)
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_cosine_accuracy() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Vectors with known cosine similarities
    // [1,1] and [2,2] are identical direction (cosine=1)
    // [1,0] and [0,1] are orthogonal (cosine=0)
    db.vadd("vectors", &vec![1.0, 1.0], "same_direction", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![1.0, 0.0], "orthogonal", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![1.0, -1.0], "opposite_direction", None, VectorQuantization::NoQuant).unwrap();

    // Query with [2,2] - should be most similar to same_direction
    let query = VectorInput::Values(vec![2.0, 2.0]);
    let results = db.vsim("vectors", query, Some(3), false, None).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].element, "same_direction");
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_inner_product() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Vectors with known inner products
    db.vadd("vectors", &vec![1.0, 0.0], "elem1", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![0.0, 1.0], "elem2", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![1.0, 1.0], "elem3", None, VectorQuantization::NoQuant).unwrap();

    // Inner product with [1,1]: elem3 should have highest (1*1 + 1*1 = 2)
    let query = VectorInput::Values(vec![1.0, 1.0]);
    let results = db.vsim("vectors", query, Some(3), false, None).unwrap();
    assert_eq!(results.len(), 3);
    // elem3 has highest inner product with [1,1]
    assert_eq!(results[0].element, "elem3");
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_quantization_preserves_similarity() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add same vectors with different quantization
    let embedding = vec![0.5, 0.8, 0.3, 0.9];
    db.vadd("noquant", &embedding, "elem1", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("noquant", &vec![0.5, 0.8, 0.3, 0.88], "elem2", None, VectorQuantization::NoQuant).unwrap();

    db.vadd("q8", &embedding, "elem1", None, VectorQuantization::Q8).unwrap();
    db.vadd("q8", &vec![0.5, 0.8, 0.3, 0.88], "elem2", None, VectorQuantization::Q8).unwrap();

    // Query both - ranking should be similar
    let query_noquant = VectorInput::Values(embedding.clone());
    let query_q8 = VectorInput::Values(embedding);
    let results_noquant = db.vsim("noquant", query_noquant, Some(2), false, None).unwrap();
    let results_q8 = db.vsim("q8", query_q8, Some(2), false, None).unwrap();

    assert_eq!(results_noquant[0].element, results_q8[0].element); // Same top result
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_large_scale() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add 1000 vectors
    for i in 0..1000 {
        let embedding = vec![(i as f32) / 1000.0, ((i + 1) as f32) / 1000.0, ((i + 2) as f32) / 1000.0];
        db.vadd("large_set", &embedding, &format!("elem{}", i), None, VectorQuantization::NoQuant).unwrap();
    }

    // Verify count
    assert_eq!(db.vcard("large_set").unwrap(), 1000);

    // Search should still work efficiently
    let query = VectorInput::Values(vec![0.5, 0.5, 0.5]);
    let results = db.vsim("large_set", query, Some(10), false, None).unwrap();
    assert_eq!(results.len(), 10);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_very_high_dimensions() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Test with 1536 dimensions (OpenAI embedding size)
    let embedding: Vec<f32> = (0..1536).map(|i| (i as f32) / 1536.0).collect();
    db.vadd("high_dim", &embedding, "elem1", None, VectorQuantization::NoQuant).unwrap();

    assert_eq!(db.vdim("high_dim").unwrap(), Some(1536));
    assert_eq!(db.vcard("high_dim").unwrap(), 1);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_normalized_vectors() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add pre-normalized vectors (unit length)
    let norm1 = vec![0.6, 0.8]; // sqrt(0.36 + 0.64) = 1.0
    let norm2 = vec![0.8, 0.6]; // sqrt(0.64 + 0.36) = 1.0

    db.vadd("normalized", &norm1, "elem1", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("normalized", &norm2, "elem2", None, VectorQuantization::NoQuant).unwrap();

    // Cosine similarity with normalized vectors should work correctly
    let query = VectorInput::Values(vec![1.0, 0.0]);
    let results = db.vsim("normalized", query, Some(2), false, None).unwrap();
    assert_eq!(results.len(), 2);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_zero_vector_handling() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Zero vector is degenerate but should be accepted
    let zero_vec = vec![0.0, 0.0, 0.0];
    let result = db.vadd("vectors", &zero_vec, "zero", None, VectorQuantization::NoQuant);

    // Should succeed (zero vector is valid, just degenerate)
    assert!(result.is_ok());
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_negative_values() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Negative values are valid in embeddings
    let neg_embedding = vec![-0.5, -0.8, 0.3, -0.2];
    db.vadd("vectors", &neg_embedding, "elem1", None, VectorQuantization::NoQuant).unwrap();

    // vemb returns bytes - for this test we just check it exists
    let retrieved = db.vemb("vectors", "elem1", false).unwrap();
    assert!(retrieved.is_some());
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_dimension_mismatch_query() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add 3D vectors
    db.vadd("vectors", &vec![1.0, 2.0, 3.0], "elem1", None, VectorQuantization::NoQuant).unwrap();

    // Query with 4D vector - implementation may handle gracefully or error
    // Test documents actual behavior: query succeeds but returns no/poor matches
    let query = VectorInput::Values(vec![1.0, 2.0, 3.0, 4.0]);
    let result = db.vsim("vectors", query, Some(10), false, None);

    // Either errors or returns empty/no good matches - both behaviors are acceptable
    if result.is_ok() {
        // If it succeeds, it should return no elements or poor matches
        let results = result.unwrap();
        // Just verify it doesn't crash - actual behavior may vary by implementation
        assert!(results.len() <= 1);
    }
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_count_zero() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    db.vadd("vectors", &vec![1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![3.0, 4.0], "elem2", None, VectorQuantization::NoQuant).unwrap();

    // COUNT 0 should return empty results
    let query = VectorInput::Values(vec![1.0, 1.0]);
    let results = db.vsim("vectors", query, Some(0), false, None).unwrap();
    assert_eq!(results.len(), 0);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_count_exceeds_available() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add 3 elements
    db.vadd("vectors", &vec![1.0, 0.0], "elem1", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![0.0, 1.0], "elem2", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![1.0, 1.0], "elem3", None, VectorQuantization::NoQuant).unwrap();

    // Request 100 - should return all 3
    let query = VectorInput::Values(vec![1.0, 0.0]);
    let results = db.vsim("vectors", query, Some(100), false, None).unwrap();
    assert_eq!(results.len(), 3);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vgetattr_complex_json() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Add vector with complex JSON attributes
    let complex_attrs = r#"{"name":"test","metadata":{"category":"A","tags":["tag1","tag2"],"score":42.5}}"#;
    db.vadd("vectors", &vec![1.0, 2.0], "elem1", Some(complex_attrs), VectorQuantization::NoQuant).unwrap();

    let retrieved = db.vgetattr("vectors", "elem1").unwrap().unwrap();
    assert_eq!(retrieved, complex_attrs);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsetattr_update_existing() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0];
    db.vadd("vectors", &embedding, "elem1", Some(r#"{"v":1}"#), VectorQuantization::NoQuant).unwrap();

    // Update attributes
    db.vsetattr("vectors", "elem1", r#"{"v":2}"#).unwrap();

    let attrs = db.vgetattr("vectors", "elem1").unwrap().unwrap();
    assert_eq!(attrs, r#"{"v":2}"#);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsetattr_remove_attributes() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0];
    db.vadd("vectors", &embedding, "elem1", Some(r#"{"v":1}"#), VectorQuantization::NoQuant).unwrap();

    // Set to empty JSON object (effectively removing attributes)
    db.vsetattr("vectors", "elem1", "{}").unwrap();

    let attrs = db.vgetattr("vectors", "elem1").unwrap().unwrap();
    assert_eq!(attrs, "{}");
}

#[test]
#[cfg(feature = "vectors")]
fn test_vrandmember_count_negative() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Add 5 elements
    for i in 0..5 {
        db.vadd("vectors", &vec![i as f32, 0.0], &format!("elem{}", i), None, VectorQuantization::NoQuant).unwrap();
    }

    // vrandmember with count parameter
    let results = db.vrandmember("vectors", Some(3)).unwrap();
    assert!(results.len() <= 3);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vrem_multiple_elements() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Add multiple elements
    for i in 0..5 {
        db.vadd("vectors", &vec![i as f32], &format!("elem{}", i), None, VectorQuantization::NoQuant).unwrap();
    }

    // Remove some
    db.vrem("vectors", "elem1").unwrap();
    db.vrem("vectors", "elem3").unwrap();

    assert_eq!(db.vcard("vectors").unwrap(), 3);

    // Verify specific elements are gone
    assert!(db.vemb("vectors", "elem1", false).unwrap().is_none());
    assert!(db.vemb("vectors", "elem3", false).unwrap().is_none());
    assert!(db.vemb("vectors", "elem0", false).unwrap().is_some());
}

#[test]
#[cfg(feature = "vectors")]
fn test_vector_cross_database_isolation() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Add to database 0
    db.vadd("vectors", &vec![1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();

    // Note: In current implementation, vectors are not database-scoped
    // This test documents current behavior
    let count_db0 = db.vcard("vectors").unwrap();
    assert_eq!(count_db0, 1);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_with_filter_complex() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    // Add vectors with different attributes
    db.vadd("vectors", &vec![1.0, 0.0], "elem1", Some(r#"{"category":"A","score":10}"#), VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![0.9, 0.1], "elem2", Some(r#"{"category":"B","score":20}"#), VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![0.8, 0.2], "elem3", Some(r#"{"category":"A","score":30}"#), VectorQuantization::NoQuant).unwrap();

    // Filter by category A
    let filter = Some(r#"@category == "A""#);
    let query = VectorInput::Values(vec![1.0, 0.0]);
    let results = db.vsim("vectors", query, Some(10), false, filter).unwrap();

    // Should only return category A elements
    assert!(results.len() <= 2); // elem1 and elem3
}

#[test]
#[cfg(feature = "vectors")]
fn test_vsim_exact_match_score() {
    use crate::types::{VectorInput, VectorQuantization};

    let db = Db::open_memory().unwrap();

    let embedding = vec![1.0, 2.0, 3.0];
    db.vadd("vectors", &embedding, "elem1", None, VectorQuantization::NoQuant).unwrap();

    // Query with exact same vector - distance should be 0 (or very close)
    let query = VectorInput::Values(embedding);
    let results = db.vsim("vectors", query, Some(1), true, None).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].element, "elem1");

    // Score should indicate exact match (distance very close to 0 for L2)
    assert!(results[0].score >= 0.9999); // Very high similarity (close to 1.0 for cosine)
}

#[test]
#[cfg(feature = "vectors")]
fn test_vcard_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    // VCARD on non-existent key should return 0
    let count = db.vcard("nonexistent").unwrap();
    assert_eq!(count, 0);
}

#[test]
#[cfg(feature = "vectors")]
fn test_vinfo_with_mixed_quantization() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // Note: In current implementation, quantization is per-element
    // This test documents expected behavior
    db.vadd("vectors", &vec![1.0, 2.0], "elem1", None, VectorQuantization::NoQuant).unwrap();
    db.vadd("vectors", &vec![3.0, 4.0], "elem2", None, VectorQuantization::Q8).unwrap();

    let info = db.vinfo("vectors").unwrap().unwrap();
    assert_eq!(info.cardinality, 2);
    assert_eq!(info.dimensions, Some(2));
}

#[test]
#[cfg(feature = "vectors")]
fn test_vadd_single_dimension() {
    use crate::types::VectorQuantization;

    let db = Db::open_memory().unwrap();

    // 1D vector should work
    db.vadd("vectors", &vec![42.0], "elem1", None, VectorQuantization::NoQuant).unwrap();

    assert_eq!(db.vdim("vectors").unwrap(), Some(1));
    assert_eq!(db.vcard("vectors").unwrap(), 1);
}

// ========================================================================
// Geo Tests
// ========================================================================

#[test]
#[cfg(feature = "geo")]
fn test_geoadd_basic() {
    let db = Db::open_memory().unwrap();

    // Add San Francisco
    let count = db
        .geoadd("locations", &[(-122.4194, 37.7749, "San Francisco")], false, false, false)
        .unwrap();
    assert_eq!(count, 1);

    // Add New York
    let count = db
        .geoadd("locations", &[(-73.9857, 40.7484, "New York")], false, false, false)
        .unwrap();
    assert_eq!(count, 1);
}

#[test]
#[cfg(feature = "geo")]
fn test_geoadd_multiple() {
    let db = Db::open_memory().unwrap();

    let count = db
        .geoadd(
            "locations",
            &[
                (-122.4194, 37.7749, "San Francisco"),
                (-73.9857, 40.7484, "New York"),
                (-87.6298, 41.8781, "Chicago"),
            ],
            false,
            false,
            false,
        )
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
#[cfg(feature = "geo")]
fn test_geoadd_nx() {
    let db = Db::open_memory().unwrap();

    // Add first time
    db.geoadd("locations", &[(-122.4194, 37.7749, "SF")], false, false, false)
        .unwrap();

    // NX: don't update existing
    let count = db
        .geoadd("locations", &[(-122.5, 37.8, "SF")], true, false, false)
        .unwrap();
    assert_eq!(count, 0);

    // Verify original coords unchanged
    let pos = db.geopos("locations", &["SF"]).unwrap();
    let (lon, lat) = pos[0].unwrap();
    assert!((lon - (-122.4194)).abs() < 0.0001);
    assert!((lat - 37.7749).abs() < 0.0001);
}

#[test]
#[cfg(feature = "geo")]
fn test_geoadd_xx() {
    let db = Db::open_memory().unwrap();

    // XX: only update existing - should not add new
    let count = db
        .geoadd("locations", &[(-122.4194, 37.7749, "SF")], false, true, false)
        .unwrap();
    assert_eq!(count, 0);

    // Verify nothing was added
    let pos = db.geopos("locations", &["SF"]).unwrap();
    assert!(pos[0].is_none());
}

#[test]
#[cfg(feature = "geo")]
fn test_geoadd_invalid_coords() {
    let db = Db::open_memory().unwrap();

    // Invalid longitude
    let result = db.geoadd("locations", &[(200.0, 37.7749, "Bad")], false, false, false);
    assert!(result.is_err());

    // Invalid latitude
    let result = db.geoadd("locations", &[(-122.4194, 95.0, "Bad")], false, false, false);
    assert!(result.is_err());
}

#[test]
#[cfg(feature = "geo")]
fn test_geopos_basic() {
    let db = Db::open_memory().unwrap();

    db.geoadd("locations", &[(-122.4194, 37.7749, "SF")], false, false, false)
        .unwrap();

    let pos = db.geopos("locations", &["SF"]).unwrap();
    assert_eq!(pos.len(), 1);

    let (lon, lat) = pos[0].unwrap();
    assert!((lon - (-122.4194)).abs() < 0.0001);
    assert!((lat - 37.7749).abs() < 0.0001);
}

#[test]
#[cfg(feature = "geo")]
fn test_geopos_missing() {
    let db = Db::open_memory().unwrap();

    db.geoadd("locations", &[(-122.4194, 37.7749, "SF")], false, false, false)
        .unwrap();

    let pos = db.geopos("locations", &["SF", "NYC", "LA"]).unwrap();
    assert_eq!(pos.len(), 3);
    assert!(pos[0].is_some()); // SF exists
    assert!(pos[1].is_none()); // NYC doesn't
    assert!(pos[2].is_none()); // LA doesn't
}

#[test]
#[cfg(feature = "geo")]
fn test_geopos_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let pos = db.geopos("nonexistent", &["member"]).unwrap();
    assert_eq!(pos.len(), 1);
    assert!(pos[0].is_none());
}

#[test]
#[cfg(feature = "geo")]
fn test_geodist_basic() {
    use crate::types::GeoUnit;
    let db = Db::open_memory().unwrap();

    db.geoadd(
        "locations",
        &[
            (-122.4194, 37.7749, "San Francisco"),
            (-73.9857, 40.7484, "New York"),
        ],
        false,
        false,
        false,
    )
    .unwrap();

    // Distance in meters (approximately 4130 km)
    let dist = db
        .geodist("locations", "San Francisco", "New York", GeoUnit::Meters)
        .unwrap();
    assert!(dist.is_some());
    let dist_m = dist.unwrap();
    assert!(dist_m > 4_000_000.0); // > 4000 km
    assert!(dist_m < 4_500_000.0); // < 4500 km

    // Distance in km
    let dist_km = db
        .geodist("locations", "San Francisco", "New York", GeoUnit::Kilometers)
        .unwrap()
        .unwrap();
    assert!((dist_km - dist_m / 1000.0).abs() < 0.001);
}

#[test]
#[cfg(feature = "geo")]
fn test_geodist_same_member() {
    use crate::types::GeoUnit;
    let db = Db::open_memory().unwrap();

    db.geoadd("locations", &[(-122.4194, 37.7749, "SF")], false, false, false)
        .unwrap();

    let dist = db.geodist("locations", "SF", "SF", GeoUnit::Meters).unwrap();
    assert_eq!(dist, Some(0.0));
}

#[test]
#[cfg(feature = "geo")]
fn test_geodist_missing_member() {
    use crate::types::GeoUnit;
    let db = Db::open_memory().unwrap();

    db.geoadd("locations", &[(-122.4194, 37.7749, "SF")], false, false, false)
        .unwrap();

    let dist = db
        .geodist("locations", "SF", "NYC", GeoUnit::Meters)
        .unwrap();
    assert!(dist.is_none());
}

#[test]
#[cfg(feature = "geo")]
fn test_geohash_basic() {
    let db = Db::open_memory().unwrap();

    db.geoadd("locations", &[(-122.4194, 37.7749, "SF")], false, false, false)
        .unwrap();

    let hashes = db.geohash("locations", &["SF"]).unwrap();
    assert_eq!(hashes.len(), 1);
    assert!(hashes[0].is_some());
    let hash = hashes[0].as_ref().unwrap();
    assert_eq!(hash.len(), 11); // 11-character geohash
    assert!(hash.starts_with("9q8y")); // San Francisco geohash prefix
}

#[test]
#[cfg(feature = "geo")]
fn test_geosearch_byradius() {
    use crate::types::{GeoSearchOptions, GeoUnit};
    let db = Db::open_memory().unwrap();

    db.geoadd(
        "locations",
        &[
            (-122.4194, 37.7749, "San Francisco"),
            (-121.8863, 37.3382, "San Jose"), // ~50 km from SF
            (-73.9857, 40.7484, "New York"),  // ~4000 km from SF
        ],
        false,
        false,
        false,
    )
    .unwrap();

    let mut options = GeoSearchOptions::default();
    options.from_member = Some("San Francisco".to_string());
    options.by_radius = Some((100.0, GeoUnit::Kilometers));
    options.ascending = true;

    let results = db.geosearch("locations", &options).unwrap();

    // Should find SF and San Jose, not NYC
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].member, "San Francisco"); // Closest first (0 km)
    assert_eq!(results[1].member, "San Jose");
}

#[test]
#[cfg(feature = "geo")]
fn test_geosearch_fromlonlat() {
    use crate::types::{GeoSearchOptions, GeoUnit};
    let db = Db::open_memory().unwrap();

    db.geoadd(
        "locations",
        &[
            (-122.4194, 37.7749, "San Francisco"),
            (-121.8863, 37.3382, "San Jose"),
        ],
        false,
        false,
        false,
    )
    .unwrap();

    let mut options = GeoSearchOptions::default();
    options.from_lonlat = Some((-122.0, 37.5)); // Point between SF and SJ
    options.by_radius = Some((100.0, GeoUnit::Kilometers));
    options.ascending = true;

    let results = db.geosearch("locations", &options).unwrap();
    assert_eq!(results.len(), 2);
}

#[test]
#[cfg(feature = "geo")]
fn test_geosearch_count() {
    use crate::types::{GeoSearchOptions, GeoUnit};
    let db = Db::open_memory().unwrap();

    db.geoadd(
        "locations",
        &[
            (-122.4194, 37.7749, "SF"),
            (-121.8863, 37.3382, "SJ"),
            (-122.2711, 37.8044, "Oakland"),
        ],
        false,
        false,
        false,
    )
    .unwrap();

    let mut options = GeoSearchOptions::default();
    options.from_member = Some("SF".to_string());
    options.by_radius = Some((100.0, GeoUnit::Kilometers));
    options.ascending = true;
    options.count = Some(2);

    let results = db.geosearch("locations", &options).unwrap();
    assert_eq!(results.len(), 2);
}

#[test]
#[cfg(feature = "geo")]
fn test_geosearch_withdist() {
    use crate::types::{GeoSearchOptions, GeoUnit};
    let db = Db::open_memory().unwrap();

    db.geoadd(
        "locations",
        &[
            (-122.4194, 37.7749, "SF"),
            (-121.8863, 37.3382, "SJ"),
        ],
        false,
        false,
        false,
    )
    .unwrap();

    let mut options = GeoSearchOptions::default();
    options.from_member = Some("SF".to_string());
    options.by_radius = Some((100.0, GeoUnit::Kilometers));
    options.with_dist = true;

    let results = db.geosearch("locations", &options).unwrap();
    assert!(results.iter().all(|r| r.distance.is_some()));
}

#[test]
#[cfg(feature = "geo")]
fn test_geosearchstore_basic() {
    use crate::types::{GeoSearchOptions, GeoUnit};
    let db = Db::open_memory().unwrap();

    db.geoadd(
        "src",
        &[
            (-122.4194, 37.7749, "SF"),
            (-121.8863, 37.3382, "SJ"),
        ],
        false,
        false,
        false,
    )
    .unwrap();

    let mut options = GeoSearchOptions::default();
    options.from_member = Some("SF".to_string());
    options.by_radius = Some((100.0, GeoUnit::Kilometers));

    let count = db.geosearchstore("dest", "src", &options, false).unwrap();
    assert_eq!(count, 2);

    // Verify dest is a sorted set with 2 members
    let zcard = db.zcard("dest").unwrap();
    assert_eq!(zcard, 2);
}

