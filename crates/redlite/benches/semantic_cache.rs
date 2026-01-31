//! Semantic Cache Benchmarks
//!
//! Benchmarks for vector similarity search performance, simulating
//! LLM semantic caching workloads.
//!
//! Run with: cargo bench --bench semantic_cache
//!
//! Scenarios tested:
//! - KNN search at various corpus sizes (100, 1K, 10K, 100K entries)
//! - Different vector dimensions (384, 768, 1536)
//! - Cache hit rate simulation
//! - Index creation and document ingestion

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use redlite::Db;
use redlite::types::{FtField, FtFieldType, FtOnType, FtSearchOptions, FtVectorOptions, FtDistanceMetric};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use tempfile::TempDir;

/// Sample sentences for semantic cache simulation
/// In production, these would come from actual LLM queries
const SAMPLE_QUERIES: &[&str] = &[
    "What is the capital of France?",
    "How do I make a chocolate cake?",
    "Explain quantum computing in simple terms",
    "What are the symptoms of the common cold?",
    "How does photosynthesis work?",
    "What is the meaning of life?",
    "How to train a neural network?",
    "What causes climate change?",
    "How do vaccines work?",
    "What is the speed of light?",
    "How to write a good resume?",
    "What is machine learning?",
    "How does the stock market work?",
    "What is blockchain technology?",
    "How to learn a new language?",
    "What is artificial intelligence?",
    "How does GPS navigation work?",
    "What causes earthquakes?",
    "How to start a business?",
    "What is the theory of relativity?",
];

/// Generate a deterministic "embedding" from text
/// Uses hash-based approach to create consistent vectors
fn text_to_embedding(text: &str, dim: usize) -> Vec<f32> {
    let mut embedding = Vec::with_capacity(dim);

    for i in 0..dim {
        let mut hasher = DefaultHasher::new();
        text.hash(&mut hasher);
        i.hash(&mut hasher);
        let hash = hasher.finish();

        // Convert hash to float in range [-1, 1]
        let value = ((hash % 2000) as f32 / 1000.0) - 1.0;
        embedding.push(value);
    }

    // Normalize the vector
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

/// Generate variations of a query (simulating semantically similar questions)
#[allow(dead_code)]
fn generate_query_variations(base: &str, count: usize) -> Vec<String> {
    let prefixes = ["", "Can you tell me ", "I want to know ", "Please explain ", "Help me understand "];
    let suffixes = ["", "?", " please", " thanks", " in detail"];

    let mut variations = Vec::with_capacity(count);
    for i in 0..count {
        let prefix = prefixes[i % prefixes.len()];
        let suffix = suffixes[(i / prefixes.len()) % suffixes.len()];
        variations.push(format!("{}{}{}", prefix, base, suffix));
    }
    variations
}

/// Setup database with semantic cache index and data
fn setup_semantic_cache(entry_count: usize, dim: usize) -> (Db, TempDir, Vec<Vec<f32>>) {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("semantic_cache.db");
    let db = Db::open(db_path.to_str().unwrap()).unwrap();

    // Create index with VECTOR field
    let mut vec_field = FtField::new("embedding", FtFieldType::Vector);
    vec_field.vector_options = Some(FtVectorOptions {
        dim: dim as u32,
        distance_metric: FtDistanceMetric::Cosine,
        ..Default::default()
    });

    let schema = vec![
        FtField::new("prompt", FtFieldType::Text),
        FtField::new("response", FtFieldType::Text),
        vec_field,
    ];

    db.ft_create("llmcache", FtOnType::Hash, &["cache:"], &schema).unwrap();

    // Generate and store entries
    let mut stored_embeddings = Vec::with_capacity(entry_count);

    for i in 0..entry_count {
        // Cycle through sample queries with variations
        let base_query = SAMPLE_QUERIES[i % SAMPLE_QUERIES.len()];
        let query = if i < SAMPLE_QUERIES.len() {
            base_query.to_string()
        } else {
            format!("{} (variant {})", base_query, i / SAMPLE_QUERIES.len())
        };

        let embedding = text_to_embedding(&query, dim);
        let embedding_json = format!("[{}]",
            embedding.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(",")
        );

        stored_embeddings.push(embedding.clone());

        db.hset(
            &format!("cache:{}", i),
            &[
                ("prompt", query.as_bytes()),
                ("response", format!("Response for: {}", query).as_bytes()),
                ("embedding", embedding_json.as_bytes()),
            ],
        ).unwrap();
    }

    (db, temp_dir, stored_embeddings)
}

/// Benchmark KNN search at various corpus sizes
fn bench_knn_search_by_size(c: &mut Criterion) {
    let mut group = c.benchmark_group("knn_search_by_corpus_size");
    group.sample_size(50);

    let dim = 384; // Common embedding dimension (e.g., MiniLM)

    for size in [100, 1000, 10000] {
        group.throughput(Throughput::Elements(1));

        let (db, _temp_dir, stored_embeddings) = setup_semantic_cache(size, dim);

        // Create a query vector (use first stored embedding as query)
        let query_vec = &stored_embeddings[0];
        let query_bytes = embedding_to_bytes(query_vec);

        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{}_entries", size)),
            &size,
            |b, _| {
                b.iter(|| {
                    let mut options = FtSearchOptions::new();
                    options.params.insert("vec".to_string(), query_bytes.clone());

                    let result = db.ft_search(
                        "llmcache",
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

/// Benchmark KNN search with different K values
fn bench_knn_search_by_k(c: &mut Criterion) {
    let mut group = c.benchmark_group("knn_search_by_k");
    group.sample_size(50);

    let dim = 384;
    let size = 10000;

    let (db, _temp_dir, stored_embeddings) = setup_semantic_cache(size, dim);
    let query_vec = &stored_embeddings[size / 2];
    let query_bytes = embedding_to_bytes(query_vec);

    for k in [1, 5, 10, 20] {
        group.throughput(Throughput::Elements(k as u64));

        group.bench_with_input(
            BenchmarkId::from_parameter(format!("k_{}", k)),
            &k,
            |b, &k| {
                b.iter(|| {
                    let mut options = FtSearchOptions::new();
                    options.params.insert("vec".to_string(), query_bytes.clone());

                    let query = format!("*=>[KNN {} @embedding $vec]", k);
                    let result = db.ft_search("llmcache", &query, &options);
                    black_box(result.unwrap());
                });
            },
        );
    }

    group.finish();
}

/// Benchmark different vector dimensions
fn bench_knn_by_dimension(c: &mut Criterion) {
    let mut group = c.benchmark_group("knn_search_by_dimension");
    group.sample_size(50);

    let size = 5000;

    for dim in [384, 768, 1536] {
        group.throughput(Throughput::Elements(1));

        let (db, _temp_dir, stored_embeddings) = setup_semantic_cache(size, dim);
        let query_vec = &stored_embeddings[0];
        let query_bytes = embedding_to_bytes(query_vec);

        group.bench_with_input(
            BenchmarkId::from_parameter(format!("{}_dim", dim)),
            &dim,
            |b, _| {
                b.iter(|| {
                    let mut options = FtSearchOptions::new();
                    options.params.insert("vec".to_string(), query_bytes.clone());

                    let result = db.ft_search(
                        "llmcache",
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

/// Benchmark cache ingestion (storing new entries)
fn bench_cache_ingestion(c: &mut Criterion) {
    let mut group = c.benchmark_group("cache_ingestion");
    group.sample_size(50);
    group.measurement_time(std::time::Duration::from_secs(10));

    let dim = 384;

    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("ingest_bench.db");
    let db = Db::open(db_path.to_str().unwrap()).unwrap();

    // Create index
    let mut vec_field = FtField::new("embedding", FtFieldType::Vector);
    vec_field.vector_options = Some(FtVectorOptions {
        dim: dim as u32,
        distance_metric: FtDistanceMetric::Cosine,
        ..Default::default()
    });

    let schema = vec![
        FtField::new("prompt", FtFieldType::Text),
        FtField::new("response", FtFieldType::Text),
        vec_field,
    ];

    db.ft_create("llmcache", FtOnType::Hash, &["cache:"], &schema).unwrap();

    let mut counter = 0;

    group.bench_function("ingest_entry", |b| {
        b.iter(|| {
            counter += 1;
            let query = format!("Test query number {}", counter);
            let embedding = text_to_embedding(&query, dim);
            let embedding_json = format!("[{}]",
                embedding.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(",")
            );

            db.hset(
                &format!("cache:{}", counter),
                &[
                    ("prompt", query.as_bytes()),
                    ("response", b"Test response"),
                    ("embedding", embedding_json.as_bytes()),
                ],
            ).unwrap();

            black_box(());
        });
    });

    group.finish();
}

/// Benchmark simulating real cache workload (mixed read/write)
fn bench_cache_workload(c: &mut Criterion) {
    let mut group = c.benchmark_group("cache_workload");
    group.sample_size(30);
    group.measurement_time(std::time::Duration::from_secs(15));

    let dim = 384;
    let initial_size = 5000;

    let (db, _temp_dir, stored_embeddings) = setup_semantic_cache(initial_size, dim);

    let mut counter = initial_size;
    let mut query_idx = 0;

    // 80% reads, 20% writes (simulating cache hit patterns)
    group.bench_function("mixed_80_20", |b| {
        b.iter(|| {
            if query_idx % 5 == 0 {
                // Write: cache miss, store new entry
                counter += 1;
                let query = format!("New query {}", counter);
                let embedding = text_to_embedding(&query, dim);
                let embedding_json = format!("[{}]",
                    embedding.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(",")
                );

                db.hset(
                    &format!("cache:{}", counter),
                    &[
                        ("prompt", query.as_bytes()),
                        ("response", b"New response"),
                        ("embedding", embedding_json.as_bytes()),
                    ],
                ).unwrap();
            } else {
                // Read: cache lookup
                let query_vec = &stored_embeddings[query_idx % stored_embeddings.len()];
                let query_bytes = embedding_to_bytes(query_vec);

                let mut options = FtSearchOptions::new();
                options.params.insert("vec".to_string(), query_bytes);

                let result = db.ft_search(
                    "llmcache",
                    "*=>[KNN 1 @embedding $vec]",
                    &options,
                );
                black_box(result.unwrap());
            }
            query_idx += 1;
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_knn_search_by_size,
    bench_knn_search_by_k,
    bench_knn_by_dimension,
    bench_cache_ingestion,
    bench_cache_workload,
);
criterion_main!(benches);
