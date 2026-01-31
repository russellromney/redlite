use crate::db::*;
use crate::types::DuplicatePolicy;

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
    let result = db.ts_range("nonexistent", 0, i64::MAX, None).unwrap();
    assert!(result.is_empty());
}

#[test]
fn test_ts_range_full() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();

    let results = db.ts_range("sensor", -1, -1, None).unwrap();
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

    let results = db.ts_range("sensor", 2000, 3000, None).unwrap();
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

    let results = db.ts_range("sensor", -1, -1, None).unwrap();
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
    assert!(db.ts_range("mykey", 0, 1000, None).is_err());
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

// --- TS.CREATE ---

#[test]
fn test_ts_create_basic() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.total_samples, 0);
    assert_eq!(info.retention, 0);
    assert_eq!(info.duplicate_policy, DuplicatePolicy::Last);
    assert_eq!(info.chunk_size, 4096);
    assert!(info.labels.is_empty());
}

#[test]
fn test_ts_create_with_options() {
    let db = Db::open_memory().unwrap();
    let labels = vec![
        ("type".to_string(), "temperature".to_string()),
        ("location".to_string(), "office".to_string()),
    ];
    db.ts_create("sensor", 86400000, DuplicatePolicy::Block, 8192, &labels).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.retention, 86400000);
    assert_eq!(info.duplicate_policy, DuplicatePolicy::Block);
    assert_eq!(info.chunk_size, 8192);
    assert_eq!(info.labels.len(), 2);
    assert_eq!(info.labels[0], ("location".to_string(), "office".to_string()));
    assert_eq!(info.labels[1], ("type".to_string(), "temperature".to_string()));
}

#[test]
fn test_ts_create_duplicate_key_error() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    assert!(db.ts_create("sensor", 0, DuplicatePolicy::Last, 4096, &[]).is_err());
}

#[test]
fn test_ts_create_then_add() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    db.ts_add("sensor", 1000, 42.5).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.total_samples, 1);
    assert_eq!(info.first_timestamp, Some(1000));
}

// --- TS.ALTER ---

#[test]
fn test_ts_alter_retention() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();

    db.ts_alter("sensor", Some(60000), None, None, None).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.retention, 60000);
    assert_eq!(info.duplicate_policy, DuplicatePolicy::Last); // unchanged
}

#[test]
fn test_ts_alter_labels() {
    let db = Db::open_memory().unwrap();
    let labels = vec![("type".to_string(), "temp".to_string())];
    db.ts_create("sensor", 0, DuplicatePolicy::Last, 4096, &labels).unwrap();

    let new_labels = vec![
        ("type".to_string(), "humidity".to_string()),
        ("area".to_string(), "lab".to_string()),
    ];
    db.ts_alter("sensor", None, None, None, Some(&new_labels)).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.labels.len(), 2);
    assert!(info.labels.contains(&("type".to_string(), "humidity".to_string())));
    assert!(info.labels.contains(&("area".to_string(), "lab".to_string())));
}

#[test]
fn test_ts_alter_nonexistent_key() {
    let db = Db::open_memory().unwrap();
    assert!(db.ts_alter("nope", Some(1000), None, None, None).is_err());
}

// --- TS.DEL ---

#[test]
fn test_ts_del_basic() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();

    let deleted = db.ts_del("sensor", 1000, 2000).unwrap();
    assert_eq!(deleted, 2);

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.total_samples, 1);
    assert_eq!(info.first_timestamp, Some(3000));
    assert_eq!(info.last_timestamp, Some(3000));
}

#[test]
fn test_ts_del_all() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();

    let deleted = db.ts_del("sensor", 0, i64::MAX).unwrap();
    assert_eq!(deleted, 2);

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.total_samples, 0);
}

#[test]
fn test_ts_del_nonexistent_key() {
    let db = Db::open_memory().unwrap();
    assert!(db.ts_del("nope", 0, 1000).is_err());
}

// --- TS.REVRANGE ---

#[test]
fn test_ts_revrange_basic() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();

    let results = db.ts_revrange("sensor", -1, -1, None).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0], (3000, 30.0));
    assert_eq!(results[1], (2000, 20.0));
    assert_eq!(results[2], (1000, 10.0));
}

#[test]
fn test_ts_revrange_bounded() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();

    let results = db.ts_revrange("sensor", 1000, 2000, None).unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0], (2000, 20.0));
    assert_eq!(results[1], (1000, 10.0));
}

#[test]
fn test_ts_revrange_agg() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1500, 20.0).unwrap();
    db.ts_add("sensor", 2000, 30.0).unwrap();
    db.ts_add("sensor", 2500, 40.0).unwrap();

    let results = db.ts_revrange_agg("sensor", 1000, 3000, "avg", 1000).unwrap();
    assert_eq!(results.len(), 2);
    // Reversed: bucket 2000 first, then bucket 1000
    assert_eq!(results[0].0, 2000);
    assert_eq!(results[1].0, 1000);
}

// --- TS.MADD ---

#[test]
fn test_ts_madd_basic() {
    let db = Db::open_memory().unwrap();
    let entries = vec![
        ("temp", 1000, 20.0),
        ("temp", 2000, 21.0),
        ("humidity", 1000, 60.0),
    ];
    let results = db.ts_madd(&entries).unwrap();
    assert_eq!(results.len(), 3);
    assert!(results[0].is_ok());
    assert!(results[1].is_ok());
    assert!(results[2].is_ok());

    let temp_info = db.ts_info("temp").unwrap().unwrap();
    assert_eq!(temp_info.total_samples, 2);
}

// --- TS.INCRBY / TS.DECRBY ---

#[test]
fn test_ts_incrby_new_key() {
    let db = Db::open_memory().unwrap();
    let ts = db.ts_incrby("counter", 5.0, 1000).unwrap();
    assert_eq!(ts, 1000);

    let (_, val) = db.ts_get("counter").unwrap().unwrap();
    assert!((val - 5.0).abs() < 0.001);
}

#[test]
fn test_ts_incrby_existing() {
    let db = Db::open_memory().unwrap();
    db.ts_add("counter", 1000, 10.0).unwrap();
    db.ts_incrby("counter", 5.0, 1000).unwrap();

    let (_, val) = db.ts_get("counter").unwrap().unwrap();
    assert!((val - 15.0).abs() < 0.001);
}

#[test]
fn test_ts_decrby() {
    let db = Db::open_memory().unwrap();
    db.ts_add("counter", 1000, 10.0).unwrap();
    db.ts_decrby("counter", 3.0, 1000).unwrap();

    let (_, val) = db.ts_get("counter").unwrap().unwrap();
    assert!((val - 7.0).abs() < 0.001);
}

#[test]
fn test_ts_incrby_nan_rejected() {
    let db = Db::open_memory().unwrap();
    assert!(db.ts_incrby("counter", f64::NAN, 1000).is_err());
    assert!(db.ts_incrby("counter", f64::INFINITY, 1000).is_err());
}

// --- NaN/Inf validation ---

#[test]
fn test_ts_add_nan_rejected() {
    let db = Db::open_memory().unwrap();
    assert!(db.ts_add("sensor", 1000, f64::NAN).is_err());
    assert!(db.ts_add("sensor", 1000, f64::INFINITY).is_err());
    assert!(db.ts_add("sensor", 1000, f64::NEG_INFINITY).is_err());
}

// --- TS.MGET / TS.QUERYINDEX ---

#[test]
fn test_ts_queryindex_and_mget() {
    let db = Db::open_memory().unwrap();

    let labels_temp = vec![
        ("type".to_string(), "temperature".to_string()),
        ("location".to_string(), "office".to_string()),
    ];
    let labels_hum = vec![
        ("type".to_string(), "humidity".to_string()),
        ("location".to_string(), "office".to_string()),
    ];
    let labels_other = vec![
        ("type".to_string(), "temperature".to_string()),
        ("location".to_string(), "lab".to_string()),
    ];

    db.ts_create("temp_office", 0, DuplicatePolicy::Last, 4096, &labels_temp).unwrap();
    db.ts_create("hum_office", 0, DuplicatePolicy::Last, 4096, &labels_hum).unwrap();
    db.ts_create("temp_lab", 0, DuplicatePolicy::Last, 4096, &labels_other).unwrap();

    db.ts_add("temp_office", 1000, 22.0).unwrap();
    db.ts_add("hum_office", 1000, 60.0).unwrap();
    db.ts_add("temp_lab", 1000, 18.0).unwrap();

    // Query by location=office
    let keys = db.ts_queryindex(&[("location", "office")]).unwrap();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&"temp_office".to_string()));
    assert!(keys.contains(&"hum_office".to_string()));

    // Query by type=temperature
    let keys = db.ts_queryindex(&[("type", "temperature")]).unwrap();
    assert_eq!(keys.len(), 2);

    // Query by both
    let keys = db.ts_queryindex(&[("type", "temperature"), ("location", "office")]).unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0], "temp_office");

    // TS.MGET with filter
    let results = db.ts_mget(&[("location", "office")]).unwrap();
    assert_eq!(results.len(), 2);
    for (key, labels, latest) in &results {
        assert!(latest.is_some());
        assert!(!labels.is_empty());
        if key == "temp_office" {
            assert_eq!(latest.unwrap().1, 22.0);
        }
    }
}

#[test]
fn test_ts_queryindex_negation_filter() {
    let db = Db::open_memory().unwrap();
    let labels_a = vec![("type".to_string(), "temp".to_string())];
    let labels_b = vec![("type".to_string(), "humidity".to_string())];
    db.ts_create("a", 0, DuplicatePolicy::Last, 4096, &labels_a).unwrap();
    db.ts_create("b", 0, DuplicatePolicy::Last, 4096, &labels_b).unwrap();

    // Negation: type != temp
    let keys = db.ts_queryindex(&[("type", "!temp")]).unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0], "b");
}

#[test]
fn test_ts_queryindex_existence_filter() {
    let db = Db::open_memory().unwrap();
    let labels_a = vec![("type".to_string(), "temp".to_string())];
    db.ts_create("a", 0, DuplicatePolicy::Last, 4096, &labels_a).unwrap();
    db.ts_create("b", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();

    // Existence: type must exist (any value)
    let keys = db.ts_queryindex(&[("type", "")]).unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0], "a");
}

// --- TS.MRANGE / TS.MREVRANGE ---

#[test]
fn test_ts_mrange_basic() {
    let db = Db::open_memory().unwrap();
    let labels = vec![("location".to_string(), "office".to_string())];
    db.ts_create("temp", 0, DuplicatePolicy::Last, 4096, &labels).unwrap();
    db.ts_create("hum", 0, DuplicatePolicy::Last, 4096, &labels).unwrap();

    db.ts_add("temp", 1000, 20.0).unwrap();
    db.ts_add("temp", 2000, 21.0).unwrap();
    db.ts_add("hum", 1000, 60.0).unwrap();

    let results = db.ts_mrange(-1, -1, None, &[("location", "office")]).unwrap();
    assert_eq!(results.len(), 2);

    for (key, _labels, samples) in &results {
        if key == "temp" {
            assert_eq!(samples.len(), 2);
            assert_eq!(samples[0], (1000, 20.0));
            assert_eq!(samples[1], (2000, 21.0));
        } else if key == "hum" {
            assert_eq!(samples.len(), 1);
        }
    }
}

#[test]
fn test_ts_mrevrange_basic() {
    let db = Db::open_memory().unwrap();
    let labels = vec![("location".to_string(), "office".to_string())];
    db.ts_create("temp", 0, DuplicatePolicy::Last, 4096, &labels).unwrap();
    db.ts_add("temp", 1000, 20.0).unwrap();
    db.ts_add("temp", 2000, 21.0).unwrap();

    let results = db.ts_mrevrange(-1, -1, None, &[("location", "office")]).unwrap();
    assert_eq!(results.len(), 1);
    let (_, _, samples) = &results[0];
    assert_eq!(samples[0], (2000, 21.0));
    assert_eq!(samples[1], (1000, 20.0));
}

#[test]
fn test_ts_mrange_with_aggregation() {
    let db = Db::open_memory().unwrap();
    let labels = vec![("type".to_string(), "temp".to_string())];
    db.ts_create("sensor", 0, DuplicatePolicy::Last, 4096, &labels).unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1500, 20.0).unwrap();
    db.ts_add("sensor", 2000, 30.0).unwrap();

    let results = db.ts_mrange(1000, 3000, Some(("avg", 1000)), &[("type", "temp")]).unwrap();
    assert_eq!(results.len(), 1);
    let (_, _, samples) = &results[0];
    assert_eq!(samples.len(), 2);
    assert!((samples[0].1 - 15.0).abs() < 0.001);
    assert!((samples[1].1 - 30.0).abs() < 0.001);
}

// --- TS.CREATERULE / TS.DELETERULE ---

#[test]
fn test_ts_createrule_and_info() {
    let db = Db::open_memory().unwrap();
    db.ts_create("source", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    db.ts_create("dest", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();

    db.ts_createrule("source", "dest", "avg", 60000, 0).unwrap();

    let info = db.ts_info("source").unwrap().unwrap();
    assert_eq!(info.rules.len(), 1);
    assert_eq!(info.rules[0].dest_key, "dest");
    assert_eq!(info.rules[0].aggregation, "avg");
    assert_eq!(info.rules[0].bucket_duration, 60000);
}

#[test]
fn test_ts_deleterule() {
    let db = Db::open_memory().unwrap();
    db.ts_create("source", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    db.ts_create("dest", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();

    db.ts_createrule("source", "dest", "avg", 60000, 0).unwrap();
    db.ts_deleterule("source", "dest").unwrap();

    let info = db.ts_info("source").unwrap().unwrap();
    assert!(info.rules.is_empty());
}

#[test]
fn test_ts_createrule_duplicate_error() {
    let db = Db::open_memory().unwrap();
    db.ts_create("source", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    db.ts_create("dest", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();

    db.ts_createrule("source", "dest", "avg", 60000, 0).unwrap();
    assert!(db.ts_createrule("source", "dest", "sum", 30000, 0).is_err());
}

#[test]
fn test_ts_createrule_same_key_error() {
    let db = Db::open_memory().unwrap();
    db.ts_create("source", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    assert!(db.ts_createrule("source", "source", "avg", 60000, 0).is_err());
}

#[test]
fn test_ts_createrule_invalid_bucket() {
    let db = Db::open_memory().unwrap();
    db.ts_create("source", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    db.ts_create("dest", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    assert!(db.ts_createrule("source", "dest", "avg", 0, 0).is_err());
    assert!(db.ts_createrule("source", "dest", "avg", -1, 0).is_err());
}

#[test]
fn test_ts_deleterule_nonexistent() {
    let db = Db::open_memory().unwrap();
    db.ts_create("source", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    db.ts_create("dest", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    assert!(db.ts_deleterule("source", "dest").is_err());
}

// --- TS.INFO with new fields ---

#[test]
fn test_ts_info_full_metadata() {
    let db = Db::open_memory().unwrap();
    let labels = vec![("type".to_string(), "temp".to_string())];
    db.ts_create("sensor", 86400000, DuplicatePolicy::Sum, 8192, &labels).unwrap();

    // Use wall-clock-relative timestamps to avoid retention pruning
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    db.ts_add("sensor", now - 1000, 10.0).unwrap();
    db.ts_add("sensor", now, 20.0).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    assert_eq!(info.total_samples, 2);
    assert_eq!(info.first_timestamp, Some(now - 1000));
    assert_eq!(info.last_timestamp, Some(now));
    assert_eq!(info.retention, 86400000);
    assert_eq!(info.duplicate_policy, DuplicatePolicy::Sum);
    assert_eq!(info.chunk_size, 8192);
    assert_eq!(info.labels, vec![("type".to_string(), "temp".to_string())]);
    assert!(info.rules.is_empty());
}

// --- DuplicatePolicy ---

#[test]
fn test_duplicate_policy_roundtrip() {
    let policies = vec![
        DuplicatePolicy::Block,
        DuplicatePolicy::First,
        DuplicatePolicy::Last,
        DuplicatePolicy::Min,
        DuplicatePolicy::Max,
        DuplicatePolicy::Sum,
    ];
    for p in policies {
        let s = p.as_str();
        let parsed = DuplicatePolicy::from_str(s).unwrap();
        assert_eq!(parsed, p);
    }
}

#[test]
fn test_duplicate_policy_case_insensitive() {
    assert_eq!(DuplicatePolicy::from_str("BLOCK"), Some(DuplicatePolicy::Block));
    assert_eq!(DuplicatePolicy::from_str("Last"), Some(DuplicatePolicy::Last));
    assert_eq!(DuplicatePolicy::from_str("max"), Some(DuplicatePolicy::Max));
    assert_eq!(DuplicatePolicy::from_str("bogus"), None);
}

// --- DuplicatePolicy enforcement ---

#[test]
fn test_ts_add_duplicate_policy_block() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::Block, 4096, &[]).unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    // Second add at same timestamp should fail with Block policy
    assert!(db.ts_add("sensor", 1000, 20.0).is_err());
    // Original value preserved
    let (_, val) = db.ts_get("sensor").unwrap().unwrap();
    assert_eq!(val, 10.0);
}

#[test]
fn test_ts_add_duplicate_policy_first() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::First, 4096, &[]).unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1000, 99.0).unwrap();
    // First value kept
    let (_, val) = db.ts_get("sensor").unwrap().unwrap();
    assert_eq!(val, 10.0);
}

#[test]
fn test_ts_add_duplicate_policy_last() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1000, 99.0).unwrap();
    // Last value wins
    let (_, val) = db.ts_get("sensor").unwrap().unwrap();
    assert_eq!(val, 99.0);
}

#[test]
fn test_ts_add_duplicate_policy_min() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::Min, 4096, &[]).unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1000, 5.0).unwrap();
    db.ts_add("sensor", 1000, 20.0).unwrap();
    // Minimum value kept
    let (_, val) = db.ts_get("sensor").unwrap().unwrap();
    assert_eq!(val, 5.0);
}

#[test]
fn test_ts_add_duplicate_policy_max() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::Max, 4096, &[]).unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1000, 50.0).unwrap();
    db.ts_add("sensor", 1000, 20.0).unwrap();
    // Maximum value kept
    let (_, val) = db.ts_get("sensor").unwrap().unwrap();
    assert_eq!(val, 50.0);
}

#[test]
fn test_ts_add_duplicate_policy_sum() {
    let db = Db::open_memory().unwrap();
    db.ts_create("sensor", 0, DuplicatePolicy::Sum, 4096, &[]).unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 1000, 5.0).unwrap();
    db.ts_add("sensor", 1000, 3.0).unwrap();
    // Values summed: 10 + 5 + 3 = 18
    let (_, val) = db.ts_get("sensor").unwrap().unwrap();
    assert!((val - 18.0).abs() < 0.001);
}

// --- Retention enforcement ---

#[test]
fn test_ts_add_retention_enforced() {
    let db = Db::open_memory().unwrap();
    // Retention of 5000ms
    db.ts_create("sensor", 5000, DuplicatePolicy::Last, 4096, &[]).unwrap();

    // Use explicit timestamps far in the past relative to "now"
    // now_ms() will be current wall clock. We use timestamps that are old enough
    // to be pruned by retention.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    // Old sample that should be pruned
    db.ts_add("sensor", now - 10000, 1.0).unwrap();
    // Recent sample within retention window
    db.ts_add("sensor", now - 1000, 2.0).unwrap();
    // Current sample
    db.ts_add("sensor", now, 3.0).unwrap();

    let info = db.ts_info("sensor").unwrap().unwrap();
    // Old sample (now - 10000) should have been pruned (retention = 5000)
    assert_eq!(info.total_samples, 2);
}

// --- Compaction rule execution ---

#[test]
fn test_ts_compaction_rule_executes() {
    let db = Db::open_memory().unwrap();
    db.ts_create("source", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    db.ts_create("dest", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();

    // Create a compaction rule: avg over 1000ms buckets
    db.ts_createrule("source", "dest", "avg", 1000, 0).unwrap();

    // Add samples to source in bucket [1000, 2000)
    db.ts_add("source", 1000, 10.0).unwrap();
    db.ts_add("source", 1500, 20.0).unwrap();

    // Dest should have the avg of bucket [1000, 2000) = avg(10, 20) = 15
    let dest_latest = db.ts_get("dest").unwrap().unwrap();
    assert_eq!(dest_latest.0, 1000); // bucket start
    assert!((dest_latest.1 - 15.0).abs() < 0.001);
}

#[test]
fn test_ts_compaction_rule_sum() {
    let db = Db::open_memory().unwrap();
    db.ts_create("source", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();
    db.ts_create("dest_sum", 0, DuplicatePolicy::Last, 4096, &[]).unwrap();

    db.ts_createrule("source", "dest_sum", "sum", 1000, 0).unwrap();

    db.ts_add("source", 1000, 10.0).unwrap();
    db.ts_add("source", 1200, 20.0).unwrap();
    db.ts_add("source", 1500, 30.0).unwrap();

    // sum of bucket [1000, 2000) = 10 + 20 + 30 = 60
    let dest_latest = db.ts_get("dest_sum").unwrap().unwrap();
    assert_eq!(dest_latest.0, 1000);
    assert!((dest_latest.1 - 60.0).abs() < 0.001);
}

// --- COUNT / LIMIT ---

#[test]
fn test_ts_range_with_count() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();
    db.ts_add("sensor", 4000, 40.0).unwrap();

    let results = db.ts_range("sensor", -1, -1, Some(2)).unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0], (1000, 10.0));
    assert_eq!(results[1], (2000, 20.0));
}

#[test]
fn test_ts_revrange_with_count() {
    let db = Db::open_memory().unwrap();
    db.ts_add("sensor", 1000, 10.0).unwrap();
    db.ts_add("sensor", 2000, 20.0).unwrap();
    db.ts_add("sensor", 3000, 30.0).unwrap();
    db.ts_add("sensor", 4000, 40.0).unwrap();

    let results = db.ts_revrange("sensor", -1, -1, Some(2)).unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0], (4000, 40.0));
    assert_eq!(results[1], (3000, 30.0));
}
