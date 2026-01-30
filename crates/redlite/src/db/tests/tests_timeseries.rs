use crate::db::*;

// --- TS.ADD basic ---

#[test]
fn test_ts_add_basic() {
    let db = Db::open_memory().unwrap();
    let ts = db.ts_add("sensor", 1000, 42.5).unwrap();
    assert_eq!(ts, 1000);
}

#[test]
fn test_ts_add_auto_timestamp() {
    let db = Db::open_memory().unwrap();
    // timestamp=0 means auto-assign current time
    let ts = db.ts_add("sensor", 0, 10.0).unwrap();
    assert!(ts > 0);
}

#[test]
fn test_ts_add_multiple_points() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.total_samples, 3);
    assert_eq!(info.first_timestamp, Some(1000));
    assert_eq!(info.last_timestamp, Some(3000));
}

// --- Regression: total_samples must not double-count on duplicate timestamps ---

#[test]
fn test_ts_add_duplicate_timestamp_no_double_count() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 42.5).unwrap();
    db.ts_add("sensor", 2000, 50.0).unwrap();

    // Update existing timestamp with new value
    db.ts_add("sensor", 1000, 99.0).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    // Must still be 2, not 3
    assert_eq!(info.total_samples, 2, "total_samples should not increment on duplicate timestamp update");
    assert_eq!(info.first_timestamp, Some(1000));
    assert_eq!(info.last_timestamp, Some(2000));
}

#[test]
fn test_ts_add_duplicate_timestamp_value_updated() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 42.5).unwrap();
    db.ts_add("sensor", 1000, 99.0).unwrap();

    let latest = db.ts_get("sensor").unwrap().unwrap();
    assert_eq!(latest, (1000, 99.0));
}

#[test]
fn test_ts_add_many_duplicates_metadata_stays_correct() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 1.0).unwrap();
    db.ts_add("sensor", 2000, 2.0).unwrap();
    db.ts_add("sensor", 3000, 3.0).unwrap();

    // Overwrite each timestamp multiple times
    for _ in 0..5 {
        db.ts_add("sensor", 1000, 10.0).unwrap();
        db.ts_add("sensor", 2000, 20.0).unwrap();
        db.ts_add("sensor", 3000, 30.0).unwrap();
    }

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.total_samples, 3, "total_samples must reflect unique timestamps only");
    assert_eq!(info.first_timestamp, Some(1000));
    assert_eq!(info.last_timestamp, Some(3000));
}

// --- TS.GET ---

#[test]
fn test_ts_get_nonexistent_key() {
    let db = Db::open_memory().unwrap();
    let result = db.ts_get("nonexistent").unwrap();
    assert!(result.is_none());
}

#[test]
fn test_ts_get_returns_latest() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap(); // inserted out of order

    let (ts, val) = db.ts_get("sensor").unwrap().unwrap();
    assert_eq!(ts, 3000);
    assert_eq!(val, 30.0);
}

// --- TS.RANGE basic ---

#[test]
fn test_ts_range_nonexistent_key() {
    let db = Db::open_memory().unwrap();
    let result = db.ts_range("nonexistent", 0, i64::MAX).unwrap();
    assert!(result.is_empty());
}

#[test]
fn test_ts_range_full() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();

    let results = db.ts_range("sensor", -1, -1).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0], (1000, 10.0));
    assert_eq!(results[1], (2000, 20.0));
    assert_eq!(results[2], (3000, 30.0));
}

#[test]
fn test_ts_range_bounded() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();
    db.ts_add("sensor", 4000, 40.0).unwrap();

    let results = db.ts_range("sensor", 2000, 3000).unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0], (2000, 20.0));
    assert_eq!(results[1], (3000, 30.0));
}

#[test]
fn test_ts_range_sorted_ascending() {
    let db = Db::open_memory().unwrap();
    // Insert out of order
    db.ts_add("sensor", 3000, 30.0).unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();

    let results = db.ts_range("sensor", -1, -1).unwrap();
    assert_eq!(results[0].0, 1000);
    assert_eq!(results[1].0, 2000);
    assert_eq!(results[2].0, 3000);
}

// --- TS.RANGE with aggregation ---

#[test]
fn test_ts_range_agg_avg() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1500, 20.0).unwrap();
    db.ts_add("sensor", 2000, 30.0).unwrap();
    db.ts_add("sensor", 2500, 40.0).unwrap();

    // Bucket of 1000ms: bucket [1000,2000) has 10+20=30/2=15, bucket [2000,3000) has 30+40=70/2=35
    let results = db.ts_range_agg("sensor", 1000, 3000, "avg", 1000).unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].0, 1000); // first bucket aligned to first_ts=1000
    assert!((results[0].1 - 15.0).abs() < 0.001);
    assert_eq!(results[1].0, 2000);
    assert!((results[1].1 - 35.0).abs() < 0.001);
}

#[test]
fn test_ts_range_agg_sum() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1500, 20.0).unwrap();
    db.ts_add("sensor", 2000, 30.0).unwrap();

    let results = db.ts_range_agg("sensor", 1000, 3000, "sum", 1000).unwrap();
    assert_eq!(results.len(), 2);
    assert!((results[0].1 - 30.0).abs() < 0.001); // 10 + 20
    assert!((results[1].1 - 30.0).abs() < 0.001); // 30
}

#[test]
fn test_ts_range_agg_min_max() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1500, 20.0).unwrap();
    db.ts_add("sensor", 2000, 5.0).unwrap();
    db.ts_add("sensor", 2500, 50.0).unwrap();

    let min_results = db.ts_range_agg("sensor", 1000, 3000, "min", 1000).unwrap();
    assert!((min_results[0].1 - 10.0).abs() < 0.001);
    assert!((min_results[1].1 - 5.0).abs() < 0.001);

    let max_results = db.ts_range_agg("sensor", 1000, 3000, "max", 1000).unwrap();
    assert!((max_results[0].1 - 20.0).abs() < 0.001);
    assert!((max_results[1].1 - 50.0).abs() < 0.001);
}

#[test]
fn test_ts_range_agg_count() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1500, 20.0).unwrap();
    db.ts_add("sensor", 2000, 30.0).unwrap();

    let results = db.ts_range_agg("sensor", 1000, 3000, "count", 1000).unwrap();
    assert_eq!(results.len(), 2);
    assert!((results[0].1 - 2.0).abs() < 0.001); // 2 points in [1000,2000)
    assert!((results[1].1 - 1.0).abs() < 0.001); // 1 point in [2000,3000)
}

#[test]
fn test_ts_range_agg_first() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1500, 20.0).unwrap();
    db.ts_add("sensor", 2000, 30.0).unwrap();
    db.ts_add("sensor", 2500, 40.0).unwrap();

    let results = db.ts_range_agg("sensor", 1000, 3000, "first", 1000).unwrap();
    assert_eq!(results.len(), 2);
    assert!((results[0].1 - 10.0).abs() < 0.001); // first in bucket: ts=1000
    assert!((results[1].1 - 30.0).abs() < 0.001); // first in bucket: ts=2000
}

#[test]
fn test_ts_range_agg_last() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1500, 20.0).unwrap();
    db.ts_add("sensor", 2000, 30.0).unwrap();
    db.ts_add("sensor", 2500, 40.0).unwrap();

    let results = db.ts_range_agg("sensor", 1000, 3000, "last", 1000).unwrap();
    assert_eq!(results.len(), 2);
    assert!((results[0].1 - 20.0).abs() < 0.001); // last in bucket: ts=1500
    assert!((results[1].1 - 40.0).abs() < 0.001); // last in bucket: ts=2500
}

// --- Regression: bucket alignment must be consistent across all aggregation types ---

#[test]
fn test_ts_range_agg_bucket_alignment_consistent() {
    let db = Db::open_memory().unwrap();
    // Data points not aligned to bucket boundaries
    db.ts_add("sensor", 1500, 10.0).unwrap();
    db.ts_add("sensor", 2500, 20.0).unwrap();
    db.ts_add("sensor", 3500, 30.0).unwrap();

    let bucket = 1000;
    let from = 1000;
    let to = 4000;

    // All aggregation types should produce the same bucket timestamps
    let avg = db.ts_range_agg("sensor", from, to, "avg", bucket).unwrap();
    let sum = db.ts_range_agg("sensor", from, to, "sum", bucket).unwrap();
    let min = db.ts_range_agg("sensor", from, to, "min", bucket).unwrap();
    let max = db.ts_range_agg("sensor", from, to, "max", bucket).unwrap();
    let count = db.ts_range_agg("sensor", from, to, "count", bucket).unwrap();
    let first = db.ts_range_agg("sensor", from, to, "first", bucket).unwrap();
    let last = db.ts_range_agg("sensor", from, to, "last", bucket).unwrap();

    // Extract bucket timestamps from each
    let avg_ts: Vec<i64> = avg.iter().map(|(ts, _)| *ts).collect();
    let sum_ts: Vec<i64> = sum.iter().map(|(ts, _)| *ts).collect();
    let min_ts: Vec<i64> = min.iter().map(|(ts, _)| *ts).collect();
    let max_ts: Vec<i64> = max.iter().map(|(ts, _)| *ts).collect();
    let count_ts: Vec<i64> = count.iter().map(|(ts, _)| *ts).collect();
    let first_ts: Vec<i64> = first.iter().map(|(ts, _)| *ts).collect();
    let last_ts: Vec<i64> = last.iter().map(|(ts, _)| *ts).collect();

    assert_eq!(avg_ts, sum_ts, "avg and sum bucket timestamps must match");
    assert_eq!(avg_ts, min_ts, "avg and min bucket timestamps must match");
    assert_eq!(avg_ts, max_ts, "avg and max bucket timestamps must match");
    assert_eq!(avg_ts, count_ts, "avg and count bucket timestamps must match");
    assert_eq!(avg_ts, first_ts, "avg and first bucket timestamps must match");
    assert_eq!(avg_ts, last_ts, "avg and last bucket timestamps must match");
}

#[test]
fn test_ts_range_agg_invalid_bucket() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();

    assert!(db.ts_range_agg("sensor", 0, 2000, "avg", 0).is_err());
    assert!(db.ts_range_agg("sensor", 0, 2000, "avg", -1).is_err());
}

#[test]
fn test_ts_range_agg_unknown_type() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();

    assert!(db.ts_range_agg("sensor", 0, 2000, "bogus", 1000).is_err());
}

// --- TS.INFO ---

#[test]
fn test_ts_info_nonexistent_key() {
    let db = Db::open_memory().unwrap();
    let result = db.ts_info("nonexistent").unwrap();
    assert!(result.is_none());
}

#[test]
fn test_ts_info_metadata_correct() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 5000, 50.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.total_samples, 3);
    assert_eq!(info.first_timestamp, Some(1000));
    assert_eq!(info.last_timestamp, Some(5000));
}

// --- WRONGTYPE ---

#[test]
fn test_ts_wrongtype() {
    let db = Db::open_memory().unwrap();
    db.set("mykey", b"hello", None).unwrap();

    // TS operations on a string key should return WrongType
    assert!(db.ts_get("mykey").is_err());
    assert!(db.ts_range("mykey", 0, 1000).is_err());
    assert!(db.ts_info("mykey").is_err());
}

// --- Multiple keys ---

#[test]
fn test_ts_independent_keys() {
    let db = Db::open_memory().unwrap();
    db.ts_add("temp", 1000, 20.0).unwrap();
    db.ts_add("temp", 2000, 21.0).unwrap();
    db.ts_add("humidity", 1000, 60.0).unwrap();

    let temp_info = db.ts_info("temp").unwrap().unwrap();
    assert_eq!(temp_info.total_samples, 2);

    let hum_info = db.ts_info("humidity").unwrap().unwrap();
    assert_eq!(hum_info.total_samples, 1);

    let temp_latest = db.ts_get("temp").unwrap().unwrap();
    assert_eq!(temp_latest, (2000, 21.0));

    let hum_latest = db.ts_get("humidity").unwrap().unwrap();
    assert_eq!(hum_latest, (1000, 60.0));
}
