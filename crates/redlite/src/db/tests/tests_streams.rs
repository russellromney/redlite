use crate::db::*;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
// --- Session 13: Stream Tests ---

#[test]
fn test_xadd_auto_id() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"field1", b"value1")];
    let id = db
        .xadd("mystream", None, &fields, false, None, None, false)
        .unwrap()
        .unwrap();

    assert!(id.ms > 0);
    assert_eq!(id.seq, 0);
}

#[test]
fn test_xadd_explicit_id() {
    let db = Db::open_memory().unwrap();

    let explicit_id = StreamId::new(1000, 5);
    let fields: Vec<(&[u8], &[u8])> = vec![(b"field1", b"value1")];
    let id = db
        .xadd(
            "mystream",
            Some(explicit_id),
            &fields,
            false,
            None,
            None,
            false,
        )
        .unwrap()
        .unwrap();

    assert_eq!(id.ms, 1000);
    assert_eq!(id.seq, 5);
}

#[test]
fn test_xadd_nomkstream() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"field1", b"value1")];
    // NOMKSTREAM should return None if stream doesn't exist
    let result = db
        .xadd("nonexistent", None, &fields, true, None, None, false)
        .unwrap();

    assert!(result.is_none());
}

#[test]
fn test_xadd_multiple_entries() {
    let db = Db::open_memory().unwrap();

    let fields1: Vec<(&[u8], &[u8])> = vec![(b"field1", b"value1")];
    let fields2: Vec<(&[u8], &[u8])> = vec![(b"field2", b"value2")];

    let id1 = db
        .xadd("mystream", None, &fields1, false, None, None, false)
        .unwrap()
        .unwrap();
    let id2 = db
        .xadd("mystream", None, &fields2, false, None, None, false)
        .unwrap()
        .unwrap();

    // Second ID should be greater than first
    assert!(id2 > id1);
}

#[test]
fn test_xlen() {
    let db = Db::open_memory().unwrap();

    assert_eq!(db.xlen("mystream").unwrap(), 0);

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("mystream", None, &fields, false, None, None, false)
        .unwrap();
    assert_eq!(db.xlen("mystream").unwrap(), 1);

    db.xadd("mystream", None, &fields, false, None, None, false)
        .unwrap();
    assert_eq!(db.xlen("mystream").unwrap(), 2);
}

#[test]
fn test_xrange() {
    let db = Db::open_memory().unwrap();

    let id1 = StreamId::new(1000, 0);
    let id2 = StreamId::new(2000, 0);
    let id3 = StreamId::new(3000, 0);

    let fields1: Vec<(&[u8], &[u8])> = vec![(b"a", b"1")];
    let fields2: Vec<(&[u8], &[u8])> = vec![(b"b", b"2")];
    let fields3: Vec<(&[u8], &[u8])> = vec![(b"c", b"3")];

    db.xadd("s", Some(id1), &fields1, false, None, None, false)
        .unwrap();
    db.xadd("s", Some(id2), &fields2, false, None, None, false)
        .unwrap();
    db.xadd("s", Some(id3), &fields3, false, None, None, false)
        .unwrap();

    // Get all entries
    let entries = db
        .xrange("s", StreamId::min(), StreamId::max(), None)
        .unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].id, id1);
    assert_eq!(entries[1].id, id2);
    assert_eq!(entries[2].id, id3);

    // Get range
    let entries = db.xrange("s", id1, id2, None).unwrap();
    assert_eq!(entries.len(), 2);

    // Get with count
    let entries = db
        .xrange("s", StreamId::min(), StreamId::max(), Some(2))
        .unwrap();
    assert_eq!(entries.len(), 2);
}

#[test]
fn test_xrevrange() {
    let db = Db::open_memory().unwrap();

    let id1 = StreamId::new(1000, 0);
    let id2 = StreamId::new(2000, 0);
    let id3 = StreamId::new(3000, 0);

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];

    db.xadd("s", Some(id1), &fields, false, None, None, false)
        .unwrap();
    db.xadd("s", Some(id2), &fields, false, None, None, false)
        .unwrap();
    db.xadd("s", Some(id3), &fields, false, None, None, false)
        .unwrap();

    // Get all entries in reverse
    let entries = db
        .xrevrange("s", StreamId::max(), StreamId::min(), None)
        .unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].id, id3);
    assert_eq!(entries[1].id, id2);
    assert_eq!(entries[2].id, id1);
}

#[test]
fn test_xread() {
    let db = Db::open_memory().unwrap();

    let id1 = StreamId::new(1000, 0);
    let id2 = StreamId::new(2000, 0);

    let fields1: Vec<(&[u8], &[u8])> = vec![(b"a", b"1")];
    let fields2: Vec<(&[u8], &[u8])> = vec![(b"b", b"2")];

    db.xadd("s", Some(id1), &fields1, false, None, None, false)
        .unwrap();
    db.xadd("s", Some(id2), &fields2, false, None, None, false)
        .unwrap();

    // Read from beginning
    let results = db.xread(&["s"], &[StreamId::new(0, 0)], None).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "s");
    assert_eq!(results[0].1.len(), 2);

    // Read after id1
    let results = db.xread(&["s"], &[id1], None).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].1.len(), 1);
    assert_eq!(results[0].1[0].id, id2);
}

#[test]
fn test_xtrim_maxlen() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    for i in 1..=5 {
        db.xadd(
            "s",
            Some(StreamId::new(i * 1000, 0)),
            &fields,
            false,
            None,
            None,
            false,
        )
        .unwrap();
    }

    assert_eq!(db.xlen("s").unwrap(), 5);

    // Trim to 3 entries
    let deleted = db.xtrim("s", Some(3), None, false).unwrap();
    assert_eq!(deleted, 2);
    assert_eq!(db.xlen("s").unwrap(), 3);

    // Verify oldest entries were removed
    let entries = db
        .xrange("s", StreamId::min(), StreamId::max(), None)
        .unwrap();
    assert_eq!(entries[0].id.ms, 3000);
}

#[test]
fn test_xtrim_minid() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    for i in 1..=5 {
        db.xadd(
            "s",
            Some(StreamId::new(i * 1000, 0)),
            &fields,
            false,
            None,
            None,
            false,
        )
        .unwrap();
    }

    // Trim entries before 3000-0
    let deleted = db
        .xtrim("s", None, Some(StreamId::new(3000, 0)), false)
        .unwrap();
    assert_eq!(deleted, 2);
    assert_eq!(db.xlen("s").unwrap(), 3);
}

#[test]
fn test_xdel() {
    let db = Db::open_memory().unwrap();

    let id1 = StreamId::new(1000, 0);
    let id2 = StreamId::new(2000, 0);
    let id3 = StreamId::new(3000, 0);

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("s", Some(id1), &fields, false, None, None, false)
        .unwrap();
    db.xadd("s", Some(id2), &fields, false, None, None, false)
        .unwrap();
    db.xadd("s", Some(id3), &fields, false, None, None, false)
        .unwrap();

    // Delete middle entry
    let deleted = db.xdel("s", &[id2]).unwrap();
    assert_eq!(deleted, 1);
    assert_eq!(db.xlen("s").unwrap(), 2);

    // Delete non-existent entry
    let deleted = db.xdel("s", &[id2]).unwrap();
    assert_eq!(deleted, 0);
}

#[test]
fn test_xinfo_stream() {
    let db = Db::open_memory().unwrap();

    let id1 = StreamId::new(1000, 0);
    let id2 = StreamId::new(2000, 0);

    let fields1: Vec<(&[u8], &[u8])> = vec![(b"a", b"1")];
    let fields2: Vec<(&[u8], &[u8])> = vec![(b"b", b"2")];

    db.xadd("s", Some(id1), &fields1, false, None, None, false)
        .unwrap();
    db.xadd("s", Some(id2), &fields2, false, None, None, false)
        .unwrap();

    let info = db.xinfo_stream("s").unwrap().unwrap();
    assert_eq!(info.length, 2);
    assert_eq!(info.last_generated_id, id2);
    assert_eq!(info.first_entry.as_ref().unwrap().id, id1);
    assert_eq!(info.last_entry.as_ref().unwrap().id, id2);
}

#[test]
fn test_xadd_maxlen() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];

    // Add entries with MAXLEN 3
    for i in 1..=5 {
        db.xadd(
            "s",
            Some(StreamId::new(i * 1000, 0)),
            &fields,
            false,
            Some(3),
            None,
            false,
        )
        .unwrap();
    }

    // Should only have 3 entries
    assert_eq!(db.xlen("s").unwrap(), 3);

    // Should have the latest 3
    let entries = db
        .xrange("s", StreamId::min(), StreamId::max(), None)
        .unwrap();
    assert_eq!(entries[0].id.ms, 3000);
}

#[test]
fn test_stream_type() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("mystream", None, &fields, false, None, None, false)
        .unwrap();

    let key_type = db.key_type("mystream").unwrap();
    assert_eq!(key_type, Some(KeyType::Stream));
}

#[test]
fn test_stream_wrong_type() {
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("mykey", b"value", None).unwrap();

    // Try to use stream operations on it
    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    let result = db.xadd("mykey", None, &fields, false, None, None, false);
    assert!(matches!(result, Err(KvError::WrongType)));

    let result = db.xlen("mykey");
    assert!(matches!(result, Err(KvError::WrongType)));
}

#[test]
fn test_stream_id_parse() {
    // Basic ID
    let id = StreamId::parse("1234-5").unwrap();
    assert_eq!(id.ms, 1234);
    assert_eq!(id.seq, 5);

    // Just timestamp
    let id = StreamId::parse("1234").unwrap();
    assert_eq!(id.ms, 1234);
    assert_eq!(id.seq, 0);

    // Min/max
    let id = StreamId::parse("-").unwrap();
    assert_eq!(id, StreamId::min());

    let id = StreamId::parse("+").unwrap();
    assert_eq!(id, StreamId::max());

    // Special values return None
    assert!(StreamId::parse("$").is_none());
    assert!(StreamId::parse(">").is_none());
}

#[test]
fn test_stream_entry_fields() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![
        (b"field1", b"value1"),
        (b"field2", b"value2"),
        (b"field3", b"value3"),
    ];
    let id = StreamId::new(1000, 0);
    db.xadd("s", Some(id), &fields, false, None, None, false)
        .unwrap();

    let entries = db
        .xrange("s", StreamId::min(), StreamId::max(), None)
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].fields.len(), 3);
    assert_eq!(entries[0].fields[0].0, b"field1");
    assert_eq!(entries[0].fields[0].1, b"value1");
}

// ==================== Consumer Group Tests (Session 14) ====================

#[test]
fn test_xgroup_create() {
    let db = Db::open_memory().unwrap();

    // Create stream first
    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();

    // Create group
    let result = db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false);
    assert!(result.is_ok());

    // Group already exists
    let result = db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false);
    assert!(matches!(result, Err(KvError::BusyGroup)));

    // Stream doesn't exist
    let result = db.xgroup_create("nonexistent", "mygroup", StreamId::new(0, 0), false);
    assert!(matches!(result, Err(KvError::NoSuchKey)));

    // MKSTREAM creates stream if it doesn't exist
    let result = db.xgroup_create("newstream", "mygroup", StreamId::new(0, 0), true);
    assert!(result.is_ok());
}

#[test]
fn test_xgroup_destroy() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    let result = db.xgroup_destroy("mystream", "mygroup");
    assert!(matches!(result, Ok(true)));

    // Destroying non-existent group returns false
    let result = db.xgroup_destroy("mystream", "mygroup");
    assert!(matches!(result, Ok(false)));
}

#[test]
fn test_xgroup_setid() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    let result = db.xgroup_setid("mystream", "mygroup", StreamId::new(1000, 0));
    assert!(result.is_ok());

    // Non-existent group
    let result = db.xgroup_setid("mystream", "nonexistent", StreamId::new(0, 0));
    assert!(matches!(result, Err(KvError::NoGroup)));

    // Non-existent key
    let result = db.xgroup_setid("nonexistent", "mygroup", StreamId::new(0, 0));
    assert!(matches!(result, Err(KvError::NoSuchKey)));
}

#[test]
fn test_xgroup_createconsumer() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    // Create consumer
    let result = db.xgroup_createconsumer("mystream", "mygroup", "consumer1");
    assert!(matches!(result, Ok(true)));

    // Consumer already exists
    let result = db.xgroup_createconsumer("mystream", "mygroup", "consumer1");
    assert!(matches!(result, Ok(false)));

    // Non-existent group
    let result = db.xgroup_createconsumer("mystream", "nonexistent", "consumer1");
    assert!(matches!(result, Err(KvError::NoGroup)));
}

#[test]
fn test_xgroup_delconsumer() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();
    db.xgroup_createconsumer("mystream", "mygroup", "consumer1")
        .unwrap();

    // Delete consumer (returns pending count)
    let result = db.xgroup_delconsumer("mystream", "mygroup", "consumer1");
    assert!(matches!(result, Ok(0)));
}

#[test]
fn test_xreadgroup_new_messages() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xadd(
        "mystream",
        Some(StreamId::new(2000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    // Read new messages with >
    let results = db
        .xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, false)
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "mystream");
    assert_eq!(results[0].1.len(), 2);
    assert_eq!(results[0].1[0].id, StreamId::new(1000, 0));
    assert_eq!(results[0].1[1].id, StreamId::new(2000, 0));

    // Reading again should return nothing (all delivered)
    let results = db
        .xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, false)
        .unwrap();
    assert!(results.is_empty());
}

#[test]
fn test_xreadgroup_pending() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xadd(
        "mystream",
        Some(StreamId::new(2000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    // First read creates pending entries
    db.xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, false)
        .unwrap();

    // Read pending entries with 0
    let results = db
        .xreadgroup("mygroup", "consumer1", &["mystream"], &["0"], None, false)
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].1.len(), 2);
}

#[test]
fn test_xreadgroup_noack() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    // Read with NOACK - should not add to pending
    db.xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, true)
        .unwrap();

    // Check pending is empty
    let summary = db.xpending_summary("mystream", "mygroup").unwrap();
    assert_eq!(summary.count, 0);
}

#[test]
fn test_xack() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xadd(
        "mystream",
        Some(StreamId::new(2000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    // Read messages to create pending entries
    db.xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, false)
        .unwrap();

    // Acknowledge one message
    let acked = db
        .xack("mystream", "mygroup", &[StreamId::new(1000, 0)])
        .unwrap();
    assert_eq!(acked, 1);

    // Check pending
    let summary = db.xpending_summary("mystream", "mygroup").unwrap();
    assert_eq!(summary.count, 1);

    // Acknowledge already acked message returns 0
    let acked = db
        .xack("mystream", "mygroup", &[StreamId::new(1000, 0)])
        .unwrap();
    assert_eq!(acked, 0);
}

#[test]
fn test_xpending_summary() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xadd(
        "mystream",
        Some(StreamId::new(2000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    // Read messages
    db.xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, false)
        .unwrap();

    let summary = db.xpending_summary("mystream", "mygroup").unwrap();
    assert_eq!(summary.count, 2);
    assert_eq!(summary.smallest_id, Some(StreamId::new(1000, 0)));
    assert_eq!(summary.largest_id, Some(StreamId::new(2000, 0)));
    assert_eq!(summary.consumers.len(), 1);
    assert_eq!(summary.consumers[0].0, "consumer1");
    assert_eq!(summary.consumers[0].1, 2);
}

#[test]
fn test_xpending_range() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xadd(
        "mystream",
        Some(StreamId::new(2000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    db.xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, false)
        .unwrap();

    let entries = db
        .xpending_range(
            "mystream",
            "mygroup",
            StreamId::min(),
            StreamId::max(),
            10,
            None,
            None,
        )
        .unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].id, StreamId::new(1000, 0));
    assert_eq!(entries[0].consumer, "consumer1");
    assert_eq!(entries[0].delivery_count, 1);
}

#[test]
fn test_xclaim() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    // Read message with consumer1
    db.xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, false)
        .unwrap();

    // Claim with consumer2 using FORCE (no min-idle-time requirement)
    let claimed = db
        .xclaim(
            "mystream",
            "mygroup",
            "consumer2",
            0,
            &[StreamId::new(1000, 0)],
            None,
            None,
            None,
            true,
            false,
        )
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, StreamId::new(1000, 0));

    // Check that pending now shows consumer2
    let entries = db
        .xpending_range(
            "mystream",
            "mygroup",
            StreamId::min(),
            StreamId::max(),
            10,
            None,
            None,
        )
        .unwrap();
    assert_eq!(entries[0].consumer, "consumer2");
}

#[test]
fn test_xclaim_justid() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    db.xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, false)
        .unwrap();

    // Claim with JUSTID - should return empty fields
    let claimed = db
        .xclaim(
            "mystream",
            "mygroup",
            "consumer2",
            0,
            &[StreamId::new(1000, 0)],
            None,
            None,
            None,
            true,
            true,
        )
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, StreamId::new(1000, 0));
    assert!(claimed[0].fields.is_empty());
}

// ==================== XAUTOCLAIM Tests ====================

#[test]
fn test_xautoclaim_basic() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("s", Some(StreamId::new(1000, 0)), &fields, false, None, None, false).unwrap();
    db.xadd("s", Some(StreamId::new(2000, 0)), &fields, false, None, None, false).unwrap();
    db.xadd("s", Some(StreamId::new(3000, 0)), &fields, false, None, None, false).unwrap();
    db.xgroup_create("s", "g", StreamId::new(0, 0), false).unwrap();

    // consumer1 reads all 3 entries
    db.xreadgroup("g", "consumer1", &["s"], &[">"], None, false).unwrap();

    // xautoclaim with 0 min-idle-time claims all from consumer1 to consumer2
    let (claimed, cursor, deleted) = db
        .xautoclaim("s", "g", "consumer2", 0, StreamId::min(), None, false)
        .unwrap();

    assert_eq!(claimed.len(), 3);
    assert_eq!(claimed[0].id, StreamId::new(1000, 0));
    assert_eq!(claimed[1].id, StreamId::new(2000, 0));
    assert_eq!(claimed[2].id, StreamId::new(3000, 0));
    assert!(deleted.is_empty());
    // All entries claimed so cursor should be 0-0 (no more)
    assert_eq!(cursor, StreamId::new(0, 0));

    // Verify pending now shows consumer2
    let entries = db
        .xpending_range("s", "g", StreamId::min(), StreamId::max(), 10, None, None)
        .unwrap();
    assert_eq!(entries.len(), 3);
    for e in &entries {
        assert_eq!(e.consumer, "consumer2");
    }
}

#[test]
fn test_xautoclaim_with_count() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    for i in 1..=5 {
        db.xadd("s", Some(StreamId::new(i * 1000, 0)), &fields, false, None, None, false).unwrap();
    }
    db.xgroup_create("s", "g", StreamId::new(0, 0), false).unwrap();
    db.xreadgroup("g", "consumer1", &["s"], &[">"], None, false).unwrap();

    // Claim only 2 entries at a time
    let (claimed, cursor, _) = db
        .xautoclaim("s", "g", "consumer2", 0, StreamId::min(), Some(2), false)
        .unwrap();

    assert_eq!(claimed.len(), 2);
    assert_eq!(claimed[0].id, StreamId::new(1000, 0));
    assert_eq!(claimed[1].id, StreamId::new(2000, 0));
    // Cursor should point past the last claimed entry (not 0-0 since there are more)
    assert!(cursor.ms > 0, "cursor should be non-zero when more entries remain");

    // Second call with the returned cursor should get the next batch
    let (claimed2, cursor2, _) = db
        .xautoclaim("s", "g", "consumer2", 0, cursor, Some(2), false)
        .unwrap();

    assert_eq!(claimed2.len(), 2);
    assert_eq!(claimed2[0].id, StreamId::new(3000, 0));
    assert_eq!(claimed2[1].id, StreamId::new(4000, 0));
    assert!(cursor2.ms > 0);

    // Third call gets the last entry
    let (claimed3, cursor3, _) = db
        .xautoclaim("s", "g", "consumer2", 0, cursor2, Some(2), false)
        .unwrap();

    assert_eq!(claimed3.len(), 1);
    assert_eq!(claimed3[0].id, StreamId::new(5000, 0));
    assert_eq!(cursor3, StreamId::new(0, 0)); // no more
}

#[test]
fn test_xautoclaim_justid() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"field1", b"value1")];
    db.xadd("s", Some(StreamId::new(1000, 0)), &fields, false, None, None, false).unwrap();
    db.xgroup_create("s", "g", StreamId::new(0, 0), false).unwrap();
    db.xreadgroup("g", "consumer1", &["s"], &[">"], None, false).unwrap();

    let (claimed, _, _) = db
        .xautoclaim("s", "g", "consumer2", 0, StreamId::min(), None, true)
        .unwrap();

    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, StreamId::new(1000, 0));
    assert!(claimed[0].fields.is_empty()); // JUSTID returns no fields
}

#[test]
fn test_xautoclaim_increments_delivery_count() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("s", Some(StreamId::new(1000, 0)), &fields, false, None, None, false).unwrap();
    db.xgroup_create("s", "g", StreamId::new(0, 0), false).unwrap();
    db.xreadgroup("g", "consumer1", &["s"], &[">"], None, false).unwrap();

    // First autoclaim: delivery_count should become 2 (1 from initial read + 1 from claim)
    db.xautoclaim("s", "g", "consumer2", 0, StreamId::min(), None, false).unwrap();

    let entries = db
        .xpending_range("s", "g", StreamId::min(), StreamId::max(), 10, None, None)
        .unwrap();
    assert_eq!(entries[0].delivery_count, 2);

    // Second autoclaim: delivery_count should become 3
    db.xautoclaim("s", "g", "consumer3", 0, StreamId::min(), None, false).unwrap();

    let entries = db
        .xpending_range("s", "g", StreamId::min(), StreamId::max(), 10, None, None)
        .unwrap();
    assert_eq!(entries[0].delivery_count, 3);
}

#[test]
fn test_xautoclaim_no_group() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("s", Some(StreamId::new(1000, 0)), &fields, false, None, None, false).unwrap();

    let result = db.xautoclaim("s", "nonexistent", "consumer1", 0, StreamId::min(), None, false);
    assert!(matches!(result, Err(KvError::NoGroup)));
}

#[test]
fn test_xautoclaim_empty_pending() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("s", Some(StreamId::new(1000, 0)), &fields, false, None, None, false).unwrap();
    db.xgroup_create("s", "g", StreamId::new(0, 0), false).unwrap();

    // No pending entries - should return empty
    let (claimed, cursor, deleted) = db
        .xautoclaim("s", "g", "consumer1", 0, StreamId::min(), None, false)
        .unwrap();

    assert!(claimed.is_empty());
    assert_eq!(cursor, StreamId::new(0, 0));
    assert!(deleted.is_empty());
}

// ==================== XSETID Tests ====================

#[test]
fn test_xsetid_basic() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("s", Some(StreamId::new(1000, 0)), &fields, false, None, None, false).unwrap();

    // Set ID to something >= current last
    let result = db.xsetid("s", StreamId::new(5000, 0));
    assert!(result.is_ok());
}

#[test]
fn test_xsetid_rejects_smaller() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("s", Some(StreamId::new(5000, 0)), &fields, false, None, None, false).unwrap();

    // Try to set ID smaller than current last
    let result = db.xsetid("s", StreamId::new(1000, 0));
    assert!(matches!(result, Err(KvError::InvalidData)));
}

#[test]
fn test_xsetid_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let result = db.xsetid("nonexistent", StreamId::new(1000, 0));
    assert!(matches!(result, Err(KvError::NoSuchKey)));
}

// ==================== XREAD with $ Tests ====================

#[test]
fn test_xread_dollar_returns_empty() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("s", Some(StreamId::new(1000, 0)), &fields, false, None, None, false).unwrap();
    db.xadd("s", Some(StreamId::new(2000, 0)), &fields, false, None, None, false).unwrap();

    // $ means "latest" - reading with StreamId::max() should return nothing
    let results = db.xread(&["s"], &[StreamId::max()], None).unwrap();
    assert!(results.is_empty());
}

// ==================== xreadgroup NOGROUP on missing stream ====================

#[test]
fn test_xreadgroup_missing_stream_returns_nogroup() {
    let db = Db::open_memory().unwrap();

    let result = db.xreadgroup("g", "consumer1", &["nonexistent"], &[">"], None, false);
    assert!(matches!(result, Err(KvError::NoGroup)));
}

#[test]
fn test_xinfo_groups() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "group1", StreamId::new(0, 0), false)
        .unwrap();
    db.xgroup_create("mystream", "group2", StreamId::new(1000, 0), false)
        .unwrap();

    let groups = db.xinfo_groups("mystream").unwrap();
    assert_eq!(groups.len(), 2);
}

#[test]
fn test_xinfo_consumers() {
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd(
        "mystream",
        Some(StreamId::new(1000, 0)),
        &fields,
        false,
        None,
        None,
        false,
    )
    .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();
    db.xgroup_createconsumer("mystream", "mygroup", "consumer1")
        .unwrap();
    db.xgroup_createconsumer("mystream", "mygroup", "consumer2")
        .unwrap();

    let consumers = db.xinfo_consumers("mystream", "mygroup").unwrap();
    assert_eq!(consumers.len(), 2);
}

// ============================================
// XREAD_BLOCK_SYNC / XREADGROUP_BLOCK_SYNC Tests (Session 35.1)
// ============================================

#[test]
fn test_xread_block_sync_immediate_data() {
    // Data already in stream - returns immediately
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"field", b"value")];
    db.xadd("mystream", None, &fields, false, None, None, false)
        .unwrap();

    let result = db
        .xread_block_sync(&["mystream"], &[StreamId::new(0, 0)], None, 1000)
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].0, "mystream");
    assert_eq!(result[0].1.len(), 1);
}

#[test]
fn test_xread_block_sync_timeout() {
    // No data - should timeout and return empty
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db
        .xread_block_sync(&["mystream"], &[StreamId::new(0, 0)], None, 200)
        .unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_empty());
    assert!(
        elapsed.as_millis() >= 180,
        "Should wait for timeout, elapsed: {:?}",
        elapsed
    );
}

#[test]
fn test_xread_block_sync_multithread() {
    // Cross-thread coordination via shared db
    let temp_dir = std::env::temp_dir();
    let db_path = temp_dir.join(format!(
        "redlite_xread_sync_test_{}.db",
        std::process::id()
    ));
    let db_path_str = db_path.to_str().unwrap();

    // Clean up
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-shm", db_path_str));
    let _ = std::fs::remove_file(format!("{}-wal", db_path_str));

    let db = Db::open(db_path_str).unwrap();

    let db_path_clone = db_path.clone();
    let pusher = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        let db2 = Db::open(db_path_clone.to_str().unwrap()).unwrap();
        let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"from_other_thread")];
        // Retry xadd: shared-cache mode can return SQLITE_LOCKED (not handled by busy_timeout)
        for attempt in 0..20 {
            match db2.xadd("crossstream", None, &fields, false, None, None, false) {
                Ok(_) => return,
                Err(_) if attempt < 19 => {
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
                Err(e) => panic!("xadd failed after retries: {}", e),
            }
        }
    });

    let start = std::time::Instant::now();
    let result = db
        .xread_block_sync(&["crossstream"], &[StreamId::new(0, 0)], None, 2000)
        .unwrap();
    let elapsed = start.elapsed();

    pusher.join().unwrap();

    assert_eq!(result.len(), 1);
    assert!(
        elapsed.as_millis() < 1500,
        "Should return before timeout, elapsed: {:?}",
        elapsed
    );

    // Cleanup
    drop(db);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-shm", db_path_str));
    let _ = std::fs::remove_file(format!("{}-wal", db_path_str));
}

#[test]
fn test_xreadgroup_block_sync_immediate() {
    // Data already in stream - returns immediately via consumer group
    let db = Db::open_memory().unwrap();

    let fields: Vec<(&[u8], &[u8])> = vec![(b"field", b"value")];
    db.xadd("mystream", None, &fields, false, None, None, false)
        .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();

    let result = db
        .xreadgroup_block_sync("mygroup", "consumer1", &["mystream"], &[">"], None, false, 1000)
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].0, "mystream");
    assert_eq!(result[0].1.len(), 1);
}

#[test]
fn test_xreadgroup_block_sync_timeout() {
    // No new data - should timeout and return empty
    let db = Db::open_memory().unwrap();

    // Create stream with one entry, then consume it
    let fields: Vec<(&[u8], &[u8])> = vec![(b"f", b"v")];
    db.xadd("mystream", None, &fields, false, None, None, false)
        .unwrap();
    db.xgroup_create("mystream", "mygroup", StreamId::new(0, 0), false)
        .unwrap();
    // Consume the entry
    db.xreadgroup("mygroup", "consumer1", &["mystream"], &[">"], None, false)
        .unwrap();

    // Now block for more - should timeout
    let start = std::time::Instant::now();
    let result = db
        .xreadgroup_block_sync("mygroup", "consumer1", &["mystream"], &[">"], None, false, 200)
        .unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_empty());
    assert!(
        elapsed.as_millis() >= 180,
        "Should wait for timeout, elapsed: {:?}",
        elapsed
    );
}

#[test]
fn test_xreadgroup_block_sync_multithread() {
    // Cross-thread coordination with consumer groups
    let temp_dir = std::env::temp_dir();
    let db_path = temp_dir.join(format!(
        "redlite_xreadgroup_sync_test_{}.db",
        std::process::id()
    ));
    let db_path_str = db_path.to_str().unwrap();

    // Clean up
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-shm", db_path_str));
    let _ = std::fs::remove_file(format!("{}-wal", db_path_str));

    let db = Db::open(db_path_str).unwrap();

    // Create stream and group
    let fields: Vec<(&[u8], &[u8])> = vec![(b"init", b"data")];
    db.xadd("jobqueue", None, &fields, false, None, None, false)
        .unwrap();
    db.xgroup_create("jobqueue", "workers", StreamId::new(0, 0), false)
        .unwrap();
    // Consume initial entry
    db.xreadgroup("workers", "worker1", &["jobqueue"], &[">"], None, false)
        .unwrap();

    let db_path_clone = db_path.clone();
    let pusher = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        let db2 = Db::open(db_path_clone.to_str().unwrap()).unwrap();
        let fields: Vec<(&[u8], &[u8])> = vec![(b"job", b"new_task")];
        // Retry xadd: shared-cache mode can return SQLITE_LOCKED (not handled by busy_timeout)
        for attempt in 0..20 {
            match db2.xadd("jobqueue", None, &fields, false, None, None, false) {
                Ok(_) => return,
                Err(_) if attempt < 19 => {
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
                Err(e) => panic!("xadd failed after retries: {}", e),
            }
        }
    });

    let start = std::time::Instant::now();
    let result = db
        .xreadgroup_block_sync("workers", "worker1", &["jobqueue"], &[">"], None, false, 2000)
        .unwrap();
    let elapsed = start.elapsed();

    pusher.join().unwrap();

    assert_eq!(result.len(), 1);
    assert!(
        elapsed.as_millis() < 1500,
        "Should return before timeout, elapsed: {:?}",
        elapsed
    );

    // Cleanup
    drop(db);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-shm", db_path_str));
    let _ = std::fs::remove_file(format!("{}-wal", db_path_str));
}

#[test]
fn test_is_server_mode_embedded() {
    // Embedded mode: no notifier attached
    let db = Db::open_memory().unwrap();
    assert!(!db.is_server_mode());
}

#[test]
fn test_is_server_mode_server() {
    // Server mode: notifier attached
    let db = Db::open_memory().unwrap();
    let notifier = Arc::new(RwLock::new(HashMap::new()));
    db.with_notifier(notifier);
    assert!(db.is_server_mode());
}

#[tokio::test]
async fn test_subscribe_key_embedded_mode() {
    // Embedded mode subscribe should return a receiver that's immediately closed
    // (because the sender is dropped after creating the channel)
    let db = Db::open_memory().unwrap();
    let mut rx = db.subscribe_key("mykey").await;

    // In embedded mode, recv() will return Err(Closed) immediately
    // because we don't hold any senders
    let result = rx.recv().await;
    assert!(matches!(
        result,
        Err(tokio::sync::broadcast::error::RecvError::Closed)
    ));
}

#[tokio::test]
async fn test_subscribe_key_server_mode() {
    // Server mode subscribe should create channel
    let db = Db::open_memory().unwrap();
    let notifier = Arc::new(RwLock::new(HashMap::new()));
    db.with_notifier(notifier.clone());

    let mut rx = db.subscribe_key("mykey").await;

    // Verify channel was created in notifier map
    {
        let map = notifier.read().unwrap();
        assert!(map.contains_key("mykey"));
    }

    // Notify and verify receiver fires
    db.notify_key("mykey").await.unwrap();
    tokio::select! {
        result = rx.recv() => {
            assert!(result.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
            panic!("Receiver should have fired after notification");
        }
    }
}

#[tokio::test]
async fn test_notify_key_creates_channel() {
    // Notifying a key that doesn't have a channel yet
    let db = Db::open_memory().unwrap();
    let notifier = Arc::new(RwLock::new(HashMap::new()));
    db.with_notifier(notifier.clone());

    // Subscribe to create channel
    let mut rx = db.subscribe_key("key1").await;

    // Notify should send to the channel
    db.notify_key("key1").await.unwrap();

    tokio::select! {
        result = rx.recv() => {
            assert!(result.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
            panic!("Receiver should have fired");
        }
    }
}

#[tokio::test]
async fn test_multiple_subscribers_same_key() {
    // Multiple subscribers should all receive notifications
    let db = Db::open_memory().unwrap();
    let notifier = Arc::new(RwLock::new(HashMap::new()));
    db.with_notifier(notifier);

    let mut rx1 = db.subscribe_key("shared").await;
    let mut rx2 = db.subscribe_key("shared").await;

    // Send notification
    db.notify_key("shared").await.unwrap();

    // Both should receive
    tokio::select! {
        r1 = rx1.recv() => {
            assert!(r1.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
            panic!("rx1 should have fired");
        }
    }

    tokio::select! {
        r2 = rx2.recv() => {
            assert!(r2.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
            panic!("rx2 should have fired");
        }
    }
}

#[tokio::test]
async fn test_different_keys_isolated() {
    // Notifying one key shouldn't affect others
    let db = Db::open_memory().unwrap();
    let notifier = Arc::new(RwLock::new(HashMap::new()));
    db.with_notifier(notifier);

    let mut rx_key1 = db.subscribe_key("key1").await;
    let mut rx_key2 = db.subscribe_key("key2").await;

    // Notify only key1
    db.notify_key("key1").await.unwrap();

    // key1 should fire
    tokio::select! {
        result = rx_key1.recv() => {
            assert!(result.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
            panic!("key1 should have fired");
        }
    }

    // key2 should NOT fire
    tokio::select! {
        _result = rx_key2.recv() => {
            panic!("key2 should not have fired");
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
            // Expected - key2 doesn't fire
        }
    }
}

#[tokio::test]
async fn test_lpush_broadcasts_in_server_mode() {
    // LPUSH should send notification after successful insert
    let db = Db::open_memory().unwrap();
    let notifier = Arc::new(RwLock::new(HashMap::new()));
    db.with_notifier(notifier);

    let mut rx = db.subscribe_key("mylist").await;

    // LPUSH should broadcast
    let len = db.lpush("mylist", &[b"value1"]).unwrap();
    assert_eq!(len, 1);

    // Wait for notification
    tokio::select! {
        result = rx.recv() => {
            assert!(result.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
            panic!("LPUSH should have broadcast notification");
        }
    }
}

#[tokio::test]
async fn test_rpush_broadcasts_in_server_mode() {
    // RPUSH should send notification after successful insert
    let db = Db::open_memory().unwrap();
    let notifier = Arc::new(RwLock::new(HashMap::new()));
    db.with_notifier(notifier);

    let mut rx = db.subscribe_key("mylist").await;

    // RPUSH should broadcast
    let len = db.rpush("mylist", &[b"value1"]).unwrap();
    assert_eq!(len, 1);

    // Wait for notification
    tokio::select! {
        result = rx.recv() => {
            assert!(result.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
            panic!("RPUSH should have broadcast notification");
        }
    }
}

#[tokio::test]
async fn test_xadd_broadcasts_in_server_mode() {
    // XADD should send notification after stream entry added
    let db = Db::open_memory().unwrap();
    let notifier = Arc::new(RwLock::new(HashMap::new()));
    db.with_notifier(notifier);

    let mut rx = db.subscribe_key("mystream").await;

    // XADD should broadcast
    let id = db
        .xadd(
            "mystream",
            None,
            &[(b"field", b"value")],
            false,
            None,
            None,
            false,
        )
        .unwrap();
    assert!(id.is_some());

    // Wait for notification
    tokio::select! {
        result = rx.recv() => {
            assert!(result.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
            panic!("XADD should have broadcast notification");
        }
    }
}

#[test]
fn test_lpush_embedded_mode_no_crash() {
    // LPUSH in embedded mode should not crash
    let db = Db::open_memory().unwrap();
    // Don't attach notifier - this is embedded mode

    // Should complete without error
    let len = db.lpush("mylist", &[b"value1"]).unwrap();
    assert_eq!(len, 1);
}

#[test]
fn test_rpush_embedded_mode_no_crash() {
    // RPUSH in embedded mode should not crash
    let db = Db::open_memory().unwrap();
    // Don't attach notifier - this is embedded mode

    // Should complete without error
    let len = db.rpush("mylist", &[b"value1"]).unwrap();
    assert_eq!(len, 1);
}

#[test]
fn test_xadd_embedded_mode_no_crash() {
    // XADD in embedded mode should not crash
    let db = Db::open_memory().unwrap();
    // Don't attach notifier - this is embedded mode

    // Should complete without error
    let id = db
        .xadd(
            "mystream",
            None,
            &[(b"field", b"value")],
            false,
            None,
            None,
            false,
        )
        .unwrap();
    assert!(id.is_some());
}

#[tokio::test]
async fn test_multiple_lpush_broadcasts() {
    // Multiple LPUSH operations should each trigger notifications
    let db = Db::open_memory().unwrap();
    let notifier = Arc::new(RwLock::new(HashMap::new()));
    db.with_notifier(notifier);

    let mut rx1 = db.subscribe_key("mylist").await;
    let mut rx2 = db.subscribe_key("mylist").await;

    // First LPUSH
    db.lpush("mylist", &[b"value1"]).unwrap();
    tokio::select! {
        result = rx1.recv() => {
            assert!(result.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
            panic!("First LPUSH should broadcast");
        }
    }

    // Second LPUSH
    db.lpush("mylist", &[b"value2"]).unwrap();
    tokio::select! {
        result = rx2.recv() => {
            assert!(result.is_ok());
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
            panic!("Second LPUSH should broadcast");
        }
    }
}

