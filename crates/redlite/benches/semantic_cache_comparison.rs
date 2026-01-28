//! Semantic Cache Comparison Benchmarks
//!
//! Compares vector search performance between:
//! - Redlite: FT.SEARCH with KNN (integrated with RediSearch)
//! - Redkart: VSIM (standalone vector sets)
//!
//! Run with: cargo bench --bench semantic_cache_comparison
//!
//! Note: Requires both redlite and redkart/embedkart crates

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use tempfile::TempDir;

// Redlite imports
use redlite::Db as RedliteDb;
use redlite::types::{FtField, FtFieldType, FtOnType, FtSearchOptions, FtVectorOptions, FtDistanceMetric};

// Redkart imports
use redkart::Db as RedkartDb;

/// Generate a deterministic "embedding" from text
fn text_to_embedding(text: &str, dim: usize) -> Vec<f32> {
    let mut embedding = Vec::with_capacity(dim);

    for i in 0..dim {
        let mut hasher = DefaultHasher::new();
        text.hash(&mut hasher);
        i.hash(&mut hasher);
        let hash = hasher.finish();
        let value = ((hash % 2000) as f32 / 1000.0) - 1.0;
        embedding.push(value);
    }

    // Normalize
    let norm: f32 = embedding.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 0.0 {
        for v in &mut embedding {
            *v /= norm;
        }
    }

    embedding
}

/// Convert f32 vector to little-endian bytes
fn embedding_to_bytes(vec: &[f32]) -> Vec<u8> {
    vec.iter().flat_map(|f| f.to_le_bytes()).collect()
}

/// Setup Redlite with semantic cache index
fn setup_redlite(entry_count: usize, dim: usize) -> (RedliteDb, TempDir, Vec<Vec<f32>>) {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("redlite_cache.db");
    let db = RedliteDb::open(db_path.to_str().unwrap()).unwrap();

    // Create FT index with VECTOR field
    let mut vec_field = FtField::new("embedding", FtFieldType::Vector);
    vec_field.vector_options = Some(FtVectorOptions {
        dim: dim as u32,
        distance_metric: FtDistanceMetric::Cosine,
        ..Default::default()
    });

    let schema = vec![
        FtField::new("prompt", FtFieldType::Text),
        vec_field,
    ];

    db.ft_create("cache", FtOnType::Hash, &["c:"], &schema).unwrap();

    let mut embeddings = Vec::with_capacity(entry_count);

    for i in 0..entry_count {
        let query = format!("Query number {} about various topics", i);
        let embedding = text_to_embedding(&query, dim);
        let embedding_json = format!("[{}]",
            embedding.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(",")
        );

        embeddings.push(embedding.clone());

        db.hset(
            &format!("c:{}", i),
            &[
                ("prompt", query.as_bytes()),
                ("embedding", embedding_json.as_bytes()),
            ],
        ).unwrap();
    }

    (db, temp_dir, embeddings)
}

/// Setup Redkart with vector set
fn setup_redkart(entry_count: usize, dim: usize) -> (RedkartDb, TempDir, Vec<Vec<f32>>) {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("redkart_cache.kart");
    let db = RedkartDb::open(db_path.to_str().unwrap()).unwrap();

    let mut embeddings = Vec::with_capacity(entry_count);

    for i in 0..entry_count {
        let query = format!("Query number {} about various topics", i);
        let embedding = text_to_embedding(&query, dim);

        embeddings.push(embedding.clone());

        // VADD to vector set
        db.vadd("cache_vectors", embedding.clone(), Some(format!("q:{}", i)), None).unwrap();

        // Store prompt separately in hash
        db.hset(&format!("c:{}", i), &[("prompt", query.as_bytes())]).unwrap();
    }

    (db, temp_dir, embeddings)
}

/// Benchmark: Redlite FT.SEARCH KNN
fn bench_redlite_knn(c: &mut Criterion) {
    let mut group = c.benchmark_group("redlite_ft_search_knn");
    group.sample_size(50);

    let dim = 384;

    for size in [100, 1000, 5000] {
        group.throughput(Throughput::Elements(1));

        let (db, _temp_dir, embeddings) = setup_redlite(size, dim);
        let query_vec = &embeddings[0];
        let query_bytes = embedding_to_bytes(query_vec);

        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{}_entries", size)),
            &size,
            |b, _| {
                b.iter(|| {
                    let mut options = FtSearchOptions::new();
                    options.params.insert("vec".to_string(), query_bytes.clone());

                    let result = db.ft_search(
                        "cache",
                        "*=>[KNN 1 @embedding $vec]",
                        &options,
                    );
                    black_box(result.unwrap());
                });
            },
        );
    }

    group.finish();
}

/// Benchmark: Redkart VSIM
fn bench_redkart_vsim(c: &mut Criterion) {
    let mut group = c.benchmark_group("redkart_vsim");
    group.sample_size(50);

    let dim = 384;

    for size in [100, 1000, 5000] {
        group.throughput(Throughput::Elements(1));

        let (db, _temp_dir, embeddings) = setup_redkart(size, dim);
        let query_vec = &embeddings[0];

        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{}_entries", size)),
            &size,
            |b, _| {
                b.iter(|| {
                    let result = db.vsim("cache_vectors", query_vec, 1, false);
                    black_box(result.unwrap());
                });
            },
        );
    }

    group.finish();
}

/// Direct comparison at fixed size
fn bench_comparison(c: &mut Criterion) {
    let mut group = c.benchmark_group("vector_search_comparison");
    group.sample_size(50);

    let dim = 384;
    let size = 1000;

    // Setup both
    let (redlite_db, _redlite_dir, redlite_embeddings) = setup_redlite(size, dim);
    let (redkart_db, _redkart_dir, redkart_embeddings) = setup_redkart(size, dim);

    let query_vec = &redlite_embeddings[0];
    let query_bytes = embedding_to_bytes(query_vec);

    group.bench_function("redlite_ft_knn", |b| {
        b.iter(|| {
            let mut options = FtSearchOptions::new();
            options.params.insert("vec".to_string(), query_bytes.clone());

            let result = redlite_db.ft_search(
                "cache",
                "*=>[KNN 1 @embedding $vec]",
                &options,
            );
            black_box(result.unwrap());
        });
    });

    group.bench_function("redkart_vsim", |b| {
        b.iter(|| {
            let result = redkart_db.vsim("cache_vectors", &redkart_embeddings[0], 1, false);
            black_box(result.unwrap());
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_redlite_knn,
    bench_redkart_vsim,
    bench_comparison,
);
criterion_main!(benches);
