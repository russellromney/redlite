use crate::db::*;
use super::{cleanup_db, temp_db_path};
// --- Session 8: Set operation tests (memory mode) ---

#[test]
fn test_sadd_smembers() {
    let db = Db::open_memory().unwrap();

    // SADD returns count of new members
    assert_eq!(db.sadd("myset", &[b"a", b"b", b"c"]).unwrap(), 3);

    // Adding duplicates should not increase count
    assert_eq!(db.sadd("myset", &[b"a", b"d"]).unwrap(), 1);

    // Check members
    let members = db.smembers("myset").unwrap();
    assert_eq!(members.len(), 4);
    assert!(members.contains(&b"a".to_vec()));
    assert!(members.contains(&b"b".to_vec()));
    assert!(members.contains(&b"c".to_vec()));
    assert!(members.contains(&b"d".to_vec()));
}

#[test]
fn test_sadd_creates_set() {
    let db = Db::open_memory().unwrap();

    db.sadd("myset", &[b"member"]).unwrap();
    assert_eq!(db.key_type("myset").unwrap(), Some(KeyType::Set));
}

#[test]
fn test_srem() {
    let db = Db::open_memory().unwrap();

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();

    // Remove one member
    assert_eq!(db.srem("myset", &[b"a"]).unwrap(), 1);
    assert_eq!(db.scard("myset").unwrap(), 2);

    // Remove multiple members (one exists, one doesn't)
    assert_eq!(db.srem("myset", &[b"b", b"nonexistent"]).unwrap(), 1);
    assert_eq!(db.scard("myset").unwrap(), 1);

    // Remove from nonexistent key
    assert_eq!(db.srem("nokey", &[b"x"]).unwrap(), 0);
}

#[test]
fn test_srem_deletes_empty_set() {
    let db = Db::open_memory().unwrap();

    db.sadd("myset", &[b"only"]).unwrap();
    db.srem("myset", &[b"only"]).unwrap();

    // Key should be deleted
    assert_eq!(db.key_type("myset").unwrap(), None);
}

#[test]
fn test_sismember() {
    let db = Db::open_memory().unwrap();

    db.sadd("myset", &[b"a", b"b"]).unwrap();

    assert!(db.sismember("myset", b"a").unwrap());
    assert!(db.sismember("myset", b"b").unwrap());
    assert!(!db.sismember("myset", b"c").unwrap());

    // Nonexistent key
    assert!(!db.sismember("nokey", b"x").unwrap());
}

#[test]
fn test_scard() {
    let db = Db::open_memory().unwrap();

    assert_eq!(db.scard("myset").unwrap(), 0);

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();
    assert_eq!(db.scard("myset").unwrap(), 3);

    db.sadd("myset", &[b"d"]).unwrap();
    assert_eq!(db.scard("myset").unwrap(), 4);
}

#[test]
fn test_spop() {
    let db = Db::open_memory().unwrap();

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();

    // Pop single
    let popped = db.spop("myset", None).unwrap();
    assert_eq!(popped.len(), 1);
    assert_eq!(db.scard("myset").unwrap(), 2);

    // Pop multiple
    let popped = db.spop("myset", Some(2)).unwrap();
    assert_eq!(popped.len(), 2);
    assert_eq!(db.scard("myset").unwrap(), 0);

    // Key should be deleted when empty
    assert_eq!(db.key_type("myset").unwrap(), None);
}

#[test]
fn test_spop_empty() {
    let db = Db::open_memory().unwrap();

    let result = db.spop("nokey", None).unwrap();
    assert!(result.is_empty());
}

#[test]
fn test_srandmember() {
    let db = Db::open_memory().unwrap();

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();

    // Get random member without removing
    let result = db.srandmember("myset", None).unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(db.scard("myset").unwrap(), 3); // Still 3 members

    // Get multiple distinct
    let result = db.srandmember("myset", Some(2)).unwrap();
    assert_eq!(result.len(), 2);

    // Positive count larger than set size
    let result = db.srandmember("myset", Some(10)).unwrap();
    assert_eq!(result.len(), 3);

    // Negative count allows duplicates
    let result = db.srandmember("myset", Some(-5)).unwrap();
    assert_eq!(result.len(), 5);
}

#[test]
fn test_srandmember_empty() {
    let db = Db::open_memory().unwrap();

    let result = db.srandmember("nokey", None).unwrap();
    assert!(result.is_empty());
}

#[test]
fn test_sdiff() {
    let db = Db::open_memory().unwrap();

    db.sadd("set1", &[b"a", b"b", b"c"]).unwrap();
    db.sadd("set2", &[b"b", b"c", b"d"]).unwrap();
    db.sadd("set3", &[b"c", b"e"]).unwrap();

    // Diff of set1 - set2
    let diff = db.sdiff(&["set1", "set2"]).unwrap();
    assert_eq!(diff.len(), 1);
    assert!(diff.contains(&b"a".to_vec()));

    // Diff of set1 - set2 - set3
    let diff = db.sdiff(&["set1", "set2", "set3"]).unwrap();
    assert_eq!(diff.len(), 1);
    assert!(diff.contains(&b"a".to_vec()));

    // Diff with nonexistent key
    let diff = db.sdiff(&["set1", "nokey"]).unwrap();
    assert_eq!(diff.len(), 3);
}

#[test]
fn test_sinter() {
    let db = Db::open_memory().unwrap();

    db.sadd("set1", &[b"a", b"b", b"c"]).unwrap();
    db.sadd("set2", &[b"b", b"c", b"d"]).unwrap();
    db.sadd("set3", &[b"c", b"e"]).unwrap();

    // Intersection of set1 and set2
    let inter = db.sinter(&["set1", "set2"]).unwrap();
    assert_eq!(inter.len(), 2);
    assert!(inter.contains(&b"b".to_vec()));
    assert!(inter.contains(&b"c".to_vec()));

    // Intersection of all three
    let inter = db.sinter(&["set1", "set2", "set3"]).unwrap();
    assert_eq!(inter.len(), 1);
    assert!(inter.contains(&b"c".to_vec()));

    // Intersection with nonexistent key returns empty
    let inter = db.sinter(&["set1", "nokey"]).unwrap();
    assert!(inter.is_empty());
}

#[test]
fn test_sunion() {
    let db = Db::open_memory().unwrap();

    db.sadd("set1", &[b"a", b"b"]).unwrap();
    db.sadd("set2", &[b"b", b"c"]).unwrap();

    let union = db.sunion(&["set1", "set2"]).unwrap();
    assert_eq!(union.len(), 3);
    assert!(union.contains(&b"a".to_vec()));
    assert!(union.contains(&b"b".to_vec()));
    assert!(union.contains(&b"c".to_vec()));

    // Union with nonexistent key
    let union = db.sunion(&["set1", "nokey"]).unwrap();
    assert_eq!(union.len(), 2);
}

#[test]
fn test_set_type() {
    let db = Db::open_memory().unwrap();

    db.sadd("myset", &[b"value"]).unwrap();
    assert_eq!(db.key_type("myset").unwrap(), Some(KeyType::Set));
}

#[test]
fn test_set_wrong_type() {
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("mystring", b"value", None).unwrap();

    // Set operations on string should fail with WrongType
    assert!(matches!(
        db.sadd("mystring", &[b"a"]),
        Err(KvError::WrongType)
    ));
    assert!(matches!(db.smembers("mystring"), Err(KvError::WrongType)));
    assert!(matches!(
        db.sismember("mystring", b"a"),
        Err(KvError::WrongType)
    ));
    assert!(matches!(db.scard("mystring"), Err(KvError::WrongType)));
    assert!(matches!(db.spop("mystring", None), Err(KvError::WrongType)));
    assert!(matches!(
        db.srandmember("mystring", None),
        Err(KvError::WrongType)
    ));
}

#[test]
fn test_set_binary_data() {
    let db = Db::open_memory().unwrap();

    let binary = vec![0u8, 1, 2, 255, 254, 253];
    db.sadd("myset", &[&binary]).unwrap();

    let members = db.smembers("myset").unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0], binary);
}

// --- Session 8: Disk tests for set operations ---

#[test]
fn test_disk_sadd_smembers() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();
    let members = db.smembers("myset").unwrap();
    assert_eq!(members.len(), 3);

    cleanup_db(&path);
}

#[test]
fn test_disk_srem_scard() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();
    assert_eq!(db.scard("myset").unwrap(), 3);

    db.srem("myset", &[b"a"]).unwrap();
    assert_eq!(db.scard("myset").unwrap(), 2);

    cleanup_db(&path);
}

#[test]
fn test_disk_sismember() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.sadd("myset", &[b"member"]).unwrap();
    assert!(db.sismember("myset", b"member").unwrap());
    assert!(!db.sismember("myset", b"other").unwrap());

    cleanup_db(&path);
}

#[test]
fn test_disk_spop() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();
    let popped = db.spop("myset", Some(2)).unwrap();
    assert_eq!(popped.len(), 2);
    assert_eq!(db.scard("myset").unwrap(), 1);

    cleanup_db(&path);
}

#[test]
fn test_disk_srandmember() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.sadd("myset", &[b"a", b"b", b"c"]).unwrap();
    let result = db.srandmember("myset", Some(2)).unwrap();
    assert_eq!(result.len(), 2);
    // Verify set unchanged
    assert_eq!(db.scard("myset").unwrap(), 3);

    cleanup_db(&path);
}

#[test]
fn test_disk_sdiff_sinter_sunion() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.sadd("set1", &[b"a", b"b", b"c"]).unwrap();
    db.sadd("set2", &[b"b", b"c", b"d"]).unwrap();

    let diff = db.sdiff(&["set1", "set2"]).unwrap();
    assert_eq!(diff.len(), 1);
    assert!(diff.contains(&b"a".to_vec()));

    let inter = db.sinter(&["set1", "set2"]).unwrap();
    assert_eq!(inter.len(), 2);

    let union = db.sunion(&["set1", "set2"]).unwrap();
    assert_eq!(union.len(), 4);

    cleanup_db(&path);
}

#[test]
fn test_disk_set_persistence() {
    let path = temp_db_path();

    // Create set and close
    {
        let db = Db::open(&path).unwrap();
        db.sadd("myset", &[b"persisted"]).unwrap();
    }

    // Reopen and verify
    {
        let db = Db::open(&path).unwrap();
        let members = db.smembers("myset").unwrap();
        assert_eq!(members, vec![b"persisted".to_vec()]);
    }

    cleanup_db(&path);
}

// --- Phase 14.3: Redis compatibility regression tests ---

#[test]
fn test_sadd_duplicate_members_overcount() {
    let db = Db::open_memory().unwrap();

    // SADD with duplicate members - should count as 1 new member, not 2
    let count = db.sadd("myset", &[b"a", b"a"]).unwrap();
    assert_eq!(count, 1, "SADD with duplicate members should count unique new members");

    // Verify only 1 member in set
    assert_eq!(db.scard("myset").unwrap(), 1);

    // Adding same member again should be 0
    let count = db.sadd("myset", &[b"a", b"a"]).unwrap();
    assert_eq!(count, 0, "SADD with existing duplicate members should return 0");
}

