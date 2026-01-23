//! Core Operations Benchmarks (Disk-based)
//!
//! Tests performance of recently optimized operations:
//! - GET (single JOIN query)
//! - SET (basic operation)
//! - MGET (batch reads)
//! - MSET (RETURNING clause)
//! - SADD (multi-row INSERT)
//!
//! Run with: cargo bench --bench core_operations

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use redlite::Db;
use rusqlite::Connection;
use tempfile::TempDir;

/// Setup database with test data
fn setup_db_with_data(count: usize) -> (Db, TempDir) {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("bench.db");
    let db = Db::open(db_path.to_str().unwrap()).unwrap();

    // Pre-populate with data
    for i in 0..count {
        db.set(&format!("key:{}", i), format!("value:{}", i).as_bytes(), None).unwrap();
    }

    (db, temp_dir)
}

fn bench_get_disk(c: &mut Criterion) {
    let mut group = c.benchmark_group("get_disk");

    for size in [100, 1000, 10000] {
        group.throughput(Throughput::Elements(1));

        let (db, _temp_dir) = setup_db_with_data(size);

        group.bench_with_input(BenchmarkId::from_parameter(size), &size, |b, &size| {
            b.iter(|| {
                let key = format!("key:{}", black_box(size / 2));
                black_box(db.get(&key).unwrap());
            });
        });
    }

    group.finish();
}

fn bench_set_disk(c: &mut Criterion) {
    let mut group = c.benchmark_group("set_disk");
    group.throughput(Throughput::Elements(1));
    group.measurement_time(std::time::Duration::from_secs(10)); // Run for 10 seconds
    group.sample_size(50); // Fewer samples, longer runs

    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("bench.db");
    let db = Db::open(db_path.to_str().unwrap()).unwrap();

    let mut counter = 0;
    group.bench_function("set", |b| {
        b.iter(|| {
            counter += 1;
            let key = format!("key:{}", counter);
            black_box(db.set(&key, b"value", None).unwrap());
        });
    });

    group.finish();
}

fn bench_mget_disk(c: &mut Criterion) {
    let mut group = c.benchmark_group("mget_disk");

    for batch_size in [10, 50, 100] {
        group.throughput(Throughput::Elements(batch_size as u64));

        let (db, _temp_dir) = setup_db_with_data(10000);

        group.bench_with_input(BenchmarkId::from_parameter(batch_size), &batch_size, |b, &batch_size| {
            let keys: Vec<String> = (0..batch_size).map(|i| format!("key:{}", i)).collect();
            let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();

            b.iter(|| {
                black_box(db.mget(&key_refs));
            });
        });
    }

    group.finish();
}

fn bench_mset_disk(c: &mut Criterion) {
    let mut group = c.benchmark_group("mset_disk");
    group.measurement_time(std::time::Duration::from_secs(10)); // Run for 10 seconds
    group.sample_size(50); // Fewer samples, longer runs

    for batch_size in [10, 50, 100] {
        group.throughput(Throughput::Elements(batch_size as u64));

        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("bench.db");
        let db = Db::open(db_path.to_str().unwrap()).unwrap();

        group.bench_with_input(BenchmarkId::from_parameter(batch_size), &batch_size, |b, &batch_size| {
            let mut counter = 0;
            b.iter(|| {
                let pairs: Vec<(String, Vec<u8>)> = (0..batch_size)
                    .map(|i| {
                        counter += 1;
                        (format!("key:{}", counter + i), format!("value:{}", i).into_bytes())
                    })
                    .collect();

                let pair_refs: Vec<(&str, &[u8])> = pairs
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_slice()))
                    .collect();

                black_box(db.mset(&pair_refs).unwrap());
            });
        });
    }

    group.finish();
}

fn bench_sadd_disk(c: &mut Criterion) {
    let mut group = c.benchmark_group("sadd_disk");
    group.measurement_time(std::time::Duration::from_secs(10)); // Run for 10 seconds
    group.sample_size(50); // Fewer samples, longer runs

    for batch_size in [10, 50, 100] {
        group.throughput(Throughput::Elements(batch_size as u64));

        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("bench.db");
        let db = Db::open(db_path.to_str().unwrap()).unwrap();

        group.bench_with_input(BenchmarkId::from_parameter(batch_size), &batch_size, |b, &batch_size| {
            let mut counter = 0;
            b.iter(|| {
                counter += 1;
                let key = format!("set:{}", counter);
                let members: Vec<Vec<u8>> = (0..batch_size)
                    .map(|i| format!("member:{}", i).into_bytes())
                    .collect();
                let member_refs: Vec<&[u8]> = members.iter().map(|v| v.as_slice()).collect();

                black_box(db.sadd(&key, &member_refs).unwrap());
            });
        });
    }

    group.finish();
}

fn bench_set_batched(c: &mut Criterion) {
    let mut group = c.benchmark_group("set_batched");
    group.measurement_time(std::time::Duration::from_secs(10)); // Run for 10 seconds
    group.sample_size(50); // Fewer samples, longer runs

    for batch_size in [100, 1000, 2000] {
        group.throughput(Throughput::Elements(batch_size as u64));

        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("bench.db");

        // Use raw SQLite to demonstrate batched transaction performance
        let conn = Connection::open(db_path).unwrap();
        conn.execute_batch("
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            CREATE TABLE IF NOT EXISTS test_keys (key TEXT PRIMARY KEY, value BLOB);
        ").unwrap();

        group.bench_with_input(BenchmarkId::from_parameter(batch_size), &batch_size, |b, &batch_size| {
            let mut counter = 0;
            b.iter(|| {
                // Batch N operations in explicit transaction
                conn.execute("BEGIN IMMEDIATE", []).unwrap();
                for _ in 0..batch_size {
                    counter += 1;
                    let key = format!("key:{}", counter);
                    conn.execute(
                        "INSERT OR REPLACE INTO test_keys (key, value) VALUES (?1, ?2)",
                        rusqlite::params![key, b"value"],
                    ).unwrap();
                }
                black_box(conn.execute("COMMIT", []).unwrap());
            });
        });
    }

    group.finish();
}

fn bench_set_wal_autocheckpoint(c: &mut Criterion) {
    let mut group = c.benchmark_group("set_wal_checkpoint");
    group.measurement_time(std::time::Duration::from_secs(10));
    group.sample_size(20); // Fewer samples since we're writing lots of data

    for checkpoint_pages in [1000, 2000, 5000] {
        // Write 5000 keys per iteration to actually trigger checkpoints
        group.throughput(Throughput::Elements(5000));

        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("bench.db");

        let conn = Connection::open(db_path).unwrap();
        conn.execute_batch(&format!("
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA wal_autocheckpoint={};
            PRAGMA page_size=4096;
            CREATE TABLE IF NOT EXISTS test_keys (key TEXT PRIMARY KEY, value BLOB);
        ", checkpoint_pages)).unwrap();

        group.bench_with_input(
            BenchmarkId::from_parameter(checkpoint_pages),
            &checkpoint_pages,
            |b, _checkpoint_pages| {
                let mut counter = 0;
                b.iter(|| {
                    // Write 5000 keys with 1KB values each = ~5MB of data
                    // This ensures we trigger checkpoints and see the difference
                    for _ in 0..5000 {
                        counter += 1;
                        let key = format!("key:{}", counter);
                        let value = vec![0u8; 1024]; // 1KB value
                        conn.execute(
                            "INSERT OR REPLACE INTO test_keys (key, value) VALUES (?1, ?2)",
                            rusqlite::params![key, value],
                        ).unwrap();
                    }
                    black_box(counter);
                });
            },
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_get_disk,
    bench_set_disk,
    bench_mget_disk,
    bench_mset_disk,
    bench_sadd_disk,
    bench_set_batched,
    bench_set_wal_autocheckpoint
);
criterion_main!(benches);
