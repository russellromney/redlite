//! Regression + unit tests for Bloom Filter and HyperLogLog

use crate::db::Db;
use crate::error::KvError;

// ========================================================================
// HyperLogLog Tests
// ========================================================================

#[test]
fn test_pfadd_basic() {
    let db = Db::open_memory().unwrap();
    // First add returns true (modified)
    assert!(db.pfadd("hll", &[b"a", b"b", b"c"]).unwrap());
    // Adding same elements returns false (not modified)
    assert!(!db.pfadd("hll", &[b"a", b"b"]).unwrap());
    // Adding new element returns true
    assert!(db.pfadd("hll", &[b"d"]).unwrap());

    let count = db.pfcount(&["hll"]).unwrap();
    assert_eq!(count, 4);
}

#[test]
fn test_pfcount_nonexistent() {
    let db = Db::open_memory().unwrap();
    assert_eq!(db.pfcount(&["nonexistent"]).unwrap(), 0);
}

#[test]
fn test_pfcount_multi_key() {
    let db = Db::open_memory().unwrap();
    db.pfadd("hll1", &[b"a", b"b", b"c"]).unwrap();
    db.pfadd("hll2", &[b"c", b"d", b"e"]).unwrap();

    // Single key counts
    assert_eq!(db.pfcount(&["hll1"]).unwrap(), 3);
    assert_eq!(db.pfcount(&["hll2"]).unwrap(), 3);

    // Union count should be ~5 (a,b,c,d,e)
    let union = db.pfcount(&["hll1", "hll2"]).unwrap();
    assert_eq!(union, 5);
}

#[test]
fn test_pfmerge_basic() {
    let db = Db::open_memory().unwrap();
    db.pfadd("src1", &[b"a", b"b"]).unwrap();
    db.pfadd("src2", &[b"c", b"d"]).unwrap();

    db.pfmerge("dest", &["src1", "src2"]).unwrap();

    let count = db.pfcount(&["dest"]).unwrap();
    assert_eq!(count, 4);
}

/// Regression: PFMERGE must preserve dest's existing registers
#[test]
fn test_pfmerge_preserves_dest() {
    let db = Db::open_memory().unwrap();
    // Add elements to dest
    db.pfadd("dest", &[b"x", b"y", b"z"]).unwrap();
    assert_eq!(db.pfcount(&["dest"]).unwrap(), 3);

    // Add different elements to source
    db.pfadd("src", &[b"a", b"b"]).unwrap();

    // Merge src into dest — dest's x,y,z must be preserved
    db.pfmerge("dest", &["src"]).unwrap();

    let count = db.pfcount(&["dest"]).unwrap();
    assert_eq!(count, 5); // x,y,z,a,b
}

/// Regression: PFMERGE with dest also in sources should work correctly
#[test]
fn test_pfmerge_dest_in_sources() {
    let db = Db::open_memory().unwrap();
    db.pfadd("key1", &[b"a", b"b"]).unwrap();
    db.pfadd("key2", &[b"c", b"d"]).unwrap();

    // Merge key1 and key2 into key1 (dest is also a source)
    db.pfmerge("key1", &["key1", "key2"]).unwrap();

    let count = db.pfcount(&["key1"]).unwrap();
    assert_eq!(count, 4);
}

#[test]
fn test_pfadd_wrongtype() {
    let db = Db::open_memory().unwrap();
    db.set("mykey", b"string_value", None).unwrap();

    let err = db.pfadd("mykey", &[b"elem"]).unwrap_err();
    assert!(matches!(err, KvError::WrongType));
}

#[test]
fn test_pfcount_wrongtype() {
    let db = Db::open_memory().unwrap();
    db.set("mykey", b"string_value", None).unwrap();

    let err = db.pfcount(&["mykey"]).unwrap_err();
    assert!(matches!(err, KvError::WrongType));
}

#[test]
fn test_pfmerge_wrongtype() {
    let db = Db::open_memory().unwrap();
    db.set("mykey", b"string_value", None).unwrap();

    // dest is wrong type
    let err = db.pfmerge("mykey", &["src"]).unwrap_err();
    assert!(matches!(err, KvError::WrongType));
}

#[test]
fn test_pfmerge_source_wrongtype() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"string_value", None).unwrap();
    db.pfadd("dest", &[b"a"]).unwrap();

    let err = db.pfmerge("dest", &["src"]).unwrap_err();
    assert!(matches!(err, KvError::WrongType));
}

#[test]
fn test_pfadd_expired_key() {
    let db = Db::open_memory().unwrap();
    // Create HLL with short TTL
    db.pfadd("hll", &[b"old"]).unwrap();
    db.pexpire("hll", 1).unwrap();

    // Wait for expiry
    std::thread::sleep(std::time::Duration::from_millis(10));

    // Should treat as new key
    assert!(db.pfadd("hll", &[b"new"]).unwrap());
    assert_eq!(db.pfcount(&["hll"]).unwrap(), 1);
}

/// Regression: PFADD with no elements creates consistent state
#[test]
fn test_pfadd_no_elements() {
    let db = Db::open_memory().unwrap();
    // Create key with no elements
    let modified = db.pfadd("hll", &[]).unwrap();
    assert!(!modified);

    // Key should exist and PFCOUNT should return 0
    assert_eq!(db.pfcount(&["hll"]).unwrap(), 0);

    // Adding elements after empty creation should work
    assert!(db.pfadd("hll", &[b"a"]).unwrap());
    assert_eq!(db.pfcount(&["hll"]).unwrap(), 1);
}

#[test]
fn test_pfcount_accuracy() {
    let db = Db::open_memory().unwrap();
    let n = 1000;
    let elements: Vec<Vec<u8>> = (0..n).map(|i| format!("elem_{}", i).into_bytes()).collect();
    let refs: Vec<&[u8]> = elements.iter().map(|e| e.as_slice()).collect();

    db.pfadd("hll", &refs).unwrap();
    let estimate = db.pfcount(&["hll"]).unwrap();

    // HyperLogLog should be within ~10% for 1000 elements
    let lower = (n as f64 * 0.9) as i64;
    let upper = (n as f64 * 1.1) as i64;
    assert!(
        estimate >= lower && estimate <= upper,
        "estimate {} not within 10% of {} (expected {}-{})",
        estimate,
        n,
        lower,
        upper
    );
}

// ========================================================================
// Bloom Filter Tests
// ========================================================================

#[test]
fn test_bf_reserve_and_add() {
    let db = Db::open_memory().unwrap();
    db.bf_reserve("bf", 0.01, 100, None, false).unwrap();

    let added = db.bf_add("bf", b"item1").unwrap();
    assert!(added);

    let exists = db.bf_exists("bf", b"item1").unwrap();
    assert!(exists);

    let not_exists = db.bf_exists("bf", b"never_added").unwrap();
    // Bloom filter might give false positive, but for a single check this is very unlikely
    assert!(!not_exists);
}

/// Regression: BF.RESERVE succeeds on expired key
#[test]
fn test_bf_reserve_expired_key() {
    let db = Db::open_memory().unwrap();
    // Create a bloom filter and make it expire
    db.bf_reserve("bf", 0.01, 100, None, false).unwrap();
    db.bf_add("bf", b"old_item").unwrap();
    db.pexpire("bf", 1).unwrap();

    std::thread::sleep(std::time::Duration::from_millis(10));

    // BF.RESERVE should succeed on expired key
    db.bf_reserve("bf", 0.05, 200, None, false).unwrap();

    // Old item should not exist in new filter
    assert!(!db.bf_exists("bf", b"old_item").unwrap());
}

#[test]
fn test_bf_reserve_existing_key_errors() {
    let db = Db::open_memory().unwrap();
    db.bf_reserve("bf", 0.01, 100, None, false).unwrap();

    // Should fail — key already exists
    let err = db.bf_reserve("bf", 0.01, 100, None, false).unwrap_err();
    assert!(err.to_string().contains("already exists"));
}

#[test]
fn test_bf_add_autocreate() {
    let db = Db::open_memory().unwrap();
    // BF.ADD on nonexistent key should auto-create
    let added = db.bf_add("bf", b"item").unwrap();
    assert!(added);
    assert!(db.bf_exists("bf", b"item").unwrap());
}

/// Regression: BF.ADD duplicate doesn't bump version
#[test]
fn test_bf_add_duplicate_no_version_bump() {
    let db = Db::open_memory().unwrap();
    db.bf_add("bf", b"item").unwrap();

    // Get version after first add
    let info1 = db.bf_info("bf").unwrap().unwrap();

    // Add same item again (duplicate)
    let added = db.bf_add("bf", b"item").unwrap();
    assert!(!added);

    // Version should not have changed
    let info2 = db.bf_info("bf").unwrap().unwrap();
    assert_eq!(info1.items_added, info2.items_added);
}

#[test]
fn test_bf_madd_basic() {
    let db = Db::open_memory().unwrap();
    let items: Vec<&[u8]> = vec![b"a", b"b", b"c"];
    let results = db.bf_madd("bf", &items).unwrap();

    assert_eq!(results.len(), 3);
    assert!(results.iter().all(|r| *r == Some(true)));

    // All items should exist
    let exists = db.bf_mexists("bf", &items).unwrap();
    assert!(exists.iter().all(|e| *e));
}

/// Regression: BF.MADD returns per-item error on NONSCALING overflow
#[test]
fn test_bf_madd_nonscaling_partial() {
    let db = Db::open_memory().unwrap();
    // Create very small NONSCALING filter
    db.bf_reserve("bf", 0.1, 5, None, true).unwrap();

    // Add 5 items to fill it
    for i in 0..5 {
        let _ = db.bf_add("bf", format!("item_{}", i).as_bytes());
    }

    // Now MADD with mix of existing and new items
    let items: Vec<Vec<u8>> = (0..10).map(|i| format!("item_{}", i).into_bytes()).collect();
    let refs: Vec<&[u8]> = items.iter().map(|i| i.as_slice()).collect();
    let results = db.bf_madd("bf", &refs).unwrap();

    assert_eq!(results.len(), 10);
    // Some results should be Some(false) (already existed) or None (overflow)
    let has_none = results.iter().any(|r| r.is_none());
    let has_some = results.iter().any(|r| r.is_some());
    assert!(has_some, "should have at least some successful results");
    // With such a small filter, new items should overflow
    assert!(has_none, "should have at least some overflow errors for new items");
}

#[test]
fn test_bf_mexists_basic() {
    let db = Db::open_memory().unwrap();
    db.bf_add("bf", b"a").unwrap();
    db.bf_add("bf", b"b").unwrap();

    let results = db.bf_mexists("bf", &[b"a", b"b", b"c"]).unwrap();
    assert!(results[0]); // a exists
    assert!(results[1]); // b exists
    // c might be false positive, but unlikely for such a small set
}

#[test]
fn test_bf_info_fields() {
    let db = Db::open_memory().unwrap();
    db.bf_reserve("bf", 0.01, 100, Some(4), false).unwrap();
    db.bf_add("bf", b"item1").unwrap();

    let info = db.bf_info("bf").unwrap().unwrap();
    assert!(info.capacity >= 100);
    assert!(info.size > 0);
    assert_eq!(info.num_filters, 1);
    assert_eq!(info.items_added, 1);
    assert!(info.num_hashes > 0);
    assert_eq!(info.expansion, 4);
}

#[test]
fn test_bf_info_nonexistent() {
    let db = Db::open_memory().unwrap();
    assert!(db.bf_info("nonexistent").unwrap().is_none());
}

#[test]
fn test_bf_card() {
    let db = Db::open_memory().unwrap();
    db.bf_add("bf", b"a").unwrap();
    db.bf_add("bf", b"b").unwrap();
    db.bf_add("bf", b"a").unwrap(); // duplicate

    let card = db.bf_card("bf").unwrap();
    assert_eq!(card, 2);
}

#[test]
fn test_bf_nonscaling_overflow() {
    let db = Db::open_memory().unwrap();
    db.bf_reserve("bf", 0.1, 3, None, true).unwrap();

    // Fill the filter
    db.bf_add("bf", b"a").unwrap();
    db.bf_add("bf", b"b").unwrap();
    db.bf_add("bf", b"c").unwrap();

    // Next unique add should fail
    let mut overflow = false;
    for i in 0..100 {
        match db.bf_add("bf", format!("new_{}", i).as_bytes()) {
            Err(e) if e.to_string().contains("full") => {
                overflow = true;
                break;
            }
            _ => {}
        }
    }
    assert!(overflow, "NONSCALING filter should eventually overflow");
}

#[test]
fn test_bf_scaling_expands() {
    let db = Db::open_memory().unwrap();
    db.bf_reserve("bf", 0.01, 10, Some(2), false).unwrap();

    // Add more items than initial capacity
    for i in 0..50 {
        db.bf_add("bf", format!("item_{}", i).as_bytes()).unwrap();
    }

    let info = db.bf_info("bf").unwrap().unwrap();
    assert!(info.num_filters > 1, "scaling filter should have expanded");
    assert!(info.capacity >= 50);
}
