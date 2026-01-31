use crate::db::*;
use super::{cleanup_db, temp_db_path};
// --- Session 9: Sorted Set operation tests (memory mode) ---

#[test]
fn test_zadd_zcard() {
    let db = Db::open_memory().unwrap();

    // ZADD returns count of new members
    assert_eq!(
        db.zadd(
            "myzset",
            &[
                ZMember::new(1.0, "a"),
                ZMember::new(2.0, "b"),
                ZMember::new(3.0, "c"),
            ]
        )
        .unwrap(),
        3
    );

    // ZCARD returns count
    assert_eq!(db.zcard("myzset").unwrap(), 3);

    // Adding duplicate members (updates score) should not increase count
    assert_eq!(
        db.zadd("myzset", &[ZMember::new(1.5, "a"), ZMember::new(4.0, "d"),])
            .unwrap(),
        1
    );
    assert_eq!(db.zcard("myzset").unwrap(), 4);
}

#[test]
fn test_zadd_creates_zset() {
    let db = Db::open_memory().unwrap();

    db.zadd("myzset", &[ZMember::new(1.0, "member")]).unwrap();
    assert_eq!(db.key_type("myzset").unwrap(), Some(KeyType::ZSet));
}

#[test]
fn test_zrem() {
    let db = Db::open_memory().unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    // Remove one member
    assert_eq!(db.zrem("myzset", &[b"a"]).unwrap(), 1);
    assert_eq!(db.zcard("myzset").unwrap(), 2);

    // Remove multiple members (one exists, one doesn't)
    assert_eq!(db.zrem("myzset", &[b"b", b"nonexistent"]).unwrap(), 1);
    assert_eq!(db.zcard("myzset").unwrap(), 1);

    // Remove from nonexistent key
    assert_eq!(db.zrem("nokey", &[b"x"]).unwrap(), 0);
}

#[test]
fn test_zrem_deletes_empty_zset() {
    let db = Db::open_memory().unwrap();

    db.zadd("myzset", &[ZMember::new(1.0, "only")]).unwrap();
    db.zrem("myzset", &[b"only"]).unwrap();

    // Key should be deleted
    assert_eq!(db.key_type("myzset").unwrap(), None);
}

#[test]
fn test_zscore() {
    let db = Db::open_memory().unwrap();

    db.zadd("myzset", &[ZMember::new(1.5, "a"), ZMember::new(2.5, "b")])
        .unwrap();

    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(1.5));
    assert_eq!(db.zscore("myzset", b"b").unwrap(), Some(2.5));
    assert_eq!(db.zscore("myzset", b"c").unwrap(), None);

    // Nonexistent key
    assert_eq!(db.zscore("nokey", b"x").unwrap(), None);
}

#[test]
fn test_zrank_zrevrank() {
    let db = Db::open_memory().unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    // ZRANK (ascending)
    assert_eq!(db.zrank("myzset", b"a").unwrap(), Some(0));
    assert_eq!(db.zrank("myzset", b"b").unwrap(), Some(1));
    assert_eq!(db.zrank("myzset", b"c").unwrap(), Some(2));
    assert_eq!(db.zrank("myzset", b"nonexistent").unwrap(), None);

    // ZREVRANK (descending)
    assert_eq!(db.zrevrank("myzset", b"a").unwrap(), Some(2));
    assert_eq!(db.zrevrank("myzset", b"b").unwrap(), Some(1));
    assert_eq!(db.zrevrank("myzset", b"c").unwrap(), Some(0));
    assert_eq!(db.zrevrank("myzset", b"nonexistent").unwrap(), None);

    // Nonexistent key
    assert_eq!(db.zrank("nokey", b"x").unwrap(), None);
    assert_eq!(db.zrevrank("nokey", b"x").unwrap(), None);
}

#[test]
fn test_zrange() {
    let db = Db::open_memory().unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    // Get all
    let members = db.zrange("myzset", 0, -1, false).unwrap();
    assert_eq!(members.len(), 3);
    assert_eq!(members[0].member, b"a");
    assert_eq!(members[1].member, b"b");
    assert_eq!(members[2].member, b"c");

    // Subset
    let members = db.zrange("myzset", 0, 1, false).unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].member, b"a");
    assert_eq!(members[1].member, b"b");

    // Negative indices
    let members = db.zrange("myzset", -2, -1, false).unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].member, b"b");
    assert_eq!(members[1].member, b"c");

    // With scores
    let members = db.zrange("myzset", 0, -1, true).unwrap();
    assert_eq!(members[0].score, 1.0);
    assert_eq!(members[1].score, 2.0);
    assert_eq!(members[2].score, 3.0);

    // Empty/nonexistent key
    let members = db.zrange("nokey", 0, -1, false).unwrap();
    assert!(members.is_empty());
}

#[test]
fn test_zrevrange() {
    let db = Db::open_memory().unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    // Get all in reverse
    let members = db.zrevrange("myzset", 0, -1, false).unwrap();
    assert_eq!(members.len(), 3);
    assert_eq!(members[0].member, b"c");
    assert_eq!(members[1].member, b"b");
    assert_eq!(members[2].member, b"a");

    // With scores
    let members = db.zrevrange("myzset", 0, 1, true).unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].member, b"c");
    assert_eq!(members[0].score, 3.0);
}

#[test]
fn test_zrangebyscore() {
    let db = Db::open_memory().unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
            ZMember::new(4.0, "d"),
        ],
    )
    .unwrap();

    // Score range
    let members = db.zrangebyscore("myzset", 2.0, 3.0, None, None).unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].member, b"b");
    assert_eq!(members[1].member, b"c");

    // With LIMIT
    let members = db
        .zrangebyscore("myzset", 1.0, 4.0, Some(1), Some(2))
        .unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].member, b"b");
    assert_eq!(members[1].member, b"c");

    // Empty range
    let members = db.zrangebyscore("myzset", 10.0, 20.0, None, None).unwrap();
    assert!(members.is_empty());
}

#[test]
fn test_zcount() {
    let db = Db::open_memory().unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    assert_eq!(db.zcount("myzset", 1.0, 3.0).unwrap(), 3);
    assert_eq!(db.zcount("myzset", 1.5, 2.5).unwrap(), 1);
    assert_eq!(db.zcount("myzset", 10.0, 20.0).unwrap(), 0);

    // Nonexistent key
    assert_eq!(db.zcount("nokey", 0.0, 100.0).unwrap(), 0);
}

#[test]
fn test_zincrby() {
    let db = Db::open_memory().unwrap();

    // Create new member
    let score = db.zincrby("myzset", 5.0, b"a").unwrap();
    assert_eq!(score, 5.0);
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(5.0));

    // Increment existing
    let score = db.zincrby("myzset", 3.5, b"a").unwrap();
    assert_eq!(score, 8.5);

    // Negative increment
    let score = db.zincrby("myzset", -2.0, b"a").unwrap();
    assert_eq!(score, 6.5);
}

#[test]
fn test_zincrby_nan_rejection() {
    let db = Db::open_memory().unwrap();

    // Set member to +inf
    db.zadd("z", &[ZMember::new(f64::INFINITY, b"a".to_vec())]).unwrap();

    // inf + (-inf) = NaN → must error
    let result = db.zincrby("z", f64::NEG_INFINITY, b"a");
    assert!(result.is_err(), "ZINCRBY inf+(-inf) should return error, not store NaN");
}

#[test]
fn test_zremrangebyrank() {
    let db = Db::open_memory().unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
            ZMember::new(4.0, "d"),
        ],
    )
    .unwrap();

    // Remove first two
    assert_eq!(db.zremrangebyrank("myzset", 0, 1).unwrap(), 2);
    assert_eq!(db.zcard("myzset").unwrap(), 2);

    let members = db.zrange("myzset", 0, -1, false).unwrap();
    assert_eq!(members[0].member, b"c");
    assert_eq!(members[1].member, b"d");

    // Nonexistent key
    assert_eq!(db.zremrangebyrank("nokey", 0, 10).unwrap(), 0);
}

#[test]
fn test_zremrangebyscore() {
    let db = Db::open_memory().unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
            ZMember::new(4.0, "d"),
        ],
    )
    .unwrap();

    // Remove middle scores
    assert_eq!(db.zremrangebyscore("myzset", 2.0, 3.0).unwrap(), 2);
    assert_eq!(db.zcard("myzset").unwrap(), 2);

    let members = db.zrange("myzset", 0, -1, false).unwrap();
    assert_eq!(members[0].member, b"a");
    assert_eq!(members[1].member, b"d");

    // Nonexistent key
    assert_eq!(db.zremrangebyscore("nokey", 0.0, 100.0).unwrap(), 0);
}

#[test]
fn test_zset_type() {
    let db = Db::open_memory().unwrap();

    db.zadd("myzset", &[ZMember::new(1.0, "value")]).unwrap();
    assert_eq!(db.key_type("myzset").unwrap(), Some(KeyType::ZSet));
}

#[test]
fn test_zset_wrong_type() {
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("mystring", b"value", None).unwrap();

    // Sorted set operations on string should fail with WrongType
    assert!(matches!(
        db.zadd("mystring", &[ZMember::new(1.0, "a")]),
        Err(KvError::WrongType)
    ));
    assert!(matches!(db.zcard("mystring"), Err(KvError::WrongType)));
    assert!(matches!(
        db.zscore("mystring", b"a"),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.zrank("mystring", b"a"),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.zrevrank("mystring", b"a"),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.zrange("mystring", 0, -1, false),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.zrevrange("mystring", 0, -1, false),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.zrangebyscore("mystring", 0.0, 10.0, None, None),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.zcount("mystring", 0.0, 10.0),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.zincrby("mystring", 1.0, b"a"),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.zremrangebyrank("mystring", 0, -1),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.zremrangebyscore("mystring", 0.0, 10.0),
        Err(KvError::WrongType)
    ));
}

#[test]
fn test_zset_score_ties() {
    let db = Db::open_memory().unwrap();

    // Same score, different members - should be ordered lexicographically
    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "c"),
            ZMember::new(1.0, "a"),
            ZMember::new(1.0, "b"),
        ],
    )
    .unwrap();

    let members = db.zrange("myzset", 0, -1, false).unwrap();
    assert_eq!(members[0].member, b"a");
    assert_eq!(members[1].member, b"b");
    assert_eq!(members[2].member, b"c");
}

// --- Session 9: Disk tests for sorted set operations ---

#[test]
fn test_disk_zadd_zcard() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();
    assert_eq!(db.zcard("myzset").unwrap(), 3);

    cleanup_db(&path);
}

#[test]
fn test_disk_zrem() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.zadd("myzset", &[ZMember::new(1.0, "a"), ZMember::new(2.0, "b")])
        .unwrap();
    db.zrem("myzset", &[b"a"]).unwrap();
    assert_eq!(db.zcard("myzset").unwrap(), 1);

    cleanup_db(&path);
}

#[test]
fn test_disk_zscore_zrank() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    assert_eq!(db.zscore("myzset", b"b").unwrap(), Some(2.0));
    assert_eq!(db.zrank("myzset", b"b").unwrap(), Some(1));
    assert_eq!(db.zrevrank("myzset", b"b").unwrap(), Some(1));

    cleanup_db(&path);
}

#[test]
fn test_disk_zrange_zrevrange() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    let members = db.zrange("myzset", 0, -1, false).unwrap();
    assert_eq!(members.len(), 3);
    assert_eq!(members[0].member, b"a");

    let members = db.zrevrange("myzset", 0, 0, false).unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].member, b"c");

    cleanup_db(&path);
}

#[test]
fn test_disk_zrangebyscore_zcount() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    let members = db.zrangebyscore("myzset", 1.5, 2.5, None, None).unwrap();
    assert_eq!(members.len(), 1);

    assert_eq!(db.zcount("myzset", 1.0, 3.0).unwrap(), 3);

    cleanup_db(&path);
}

#[test]
fn test_disk_zincrby() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.zincrby("myzset", 5.0, b"a").unwrap();
    db.zincrby("myzset", 3.0, b"a").unwrap();
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(8.0));

    cleanup_db(&path);
}

#[test]
fn test_disk_zremrange() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    assert_eq!(db.zremrangebyrank("myzset", 0, 0).unwrap(), 1);
    assert_eq!(db.zcard("myzset").unwrap(), 2);

    assert_eq!(db.zremrangebyscore("myzset", 3.0, 3.0).unwrap(), 1);
    assert_eq!(db.zcard("myzset").unwrap(), 1);

    cleanup_db(&path);
}

#[test]
fn test_disk_zset_persistence() {
    let path = temp_db_path();

    // Create sorted set and close
    {
        let db = Db::open(&path).unwrap();
        db.zadd("myzset", &[ZMember::new(1.0, "a"), ZMember::new(2.0, "b")])
            .unwrap();
    }

    // Reopen and verify
    {
        let db = Db::open(&path).unwrap();
        assert_eq!(db.zcard("myzset").unwrap(), 2);
        let members = db.zrange("myzset", 0, -1, true).unwrap();
        assert_eq!(members[0].member, b"a");
        assert_eq!(members[0].score, 1.0);
        assert_eq!(members[1].member, b"b");
        assert_eq!(members[1].score, 2.0);
    }

    cleanup_db(&path);
}

// --- Phase 14.1 Redis Compatibility Regression Tests ---

#[test]
fn test_zadd_duplicate_members_in_batch_returns_correct_count() {
    // Redis: ZADD key 1 a 2 a returns 1 (one new member), not 2
    let db = Db::open_memory().unwrap();

    // Batch with same member twice should count as 1 new addition
    let count = db
        .zadd("myzset", &[ZMember::new(1.0, "a"), ZMember::new(2.0, "a")])
        .unwrap();
    assert_eq!(count, 1, "duplicate member in batch should count as 1 new");

    // Score should be the last one set (2.0)
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(2.0));

    // Now add same member again - should be 0 new
    let count = db
        .zadd("myzset", &[ZMember::new(3.0, "a"), ZMember::new(4.0, "a")])
        .unwrap();
    assert_eq!(count, 0, "re-adding existing member should return 0");

    // Mix of new and duplicate
    let count = db
        .zadd(
            "myzset",
            &[
                ZMember::new(1.0, "a"),
                ZMember::new(2.0, "b"),
                ZMember::new(3.0, "a"),
                ZMember::new(4.0, "c"),
            ],
        )
        .unwrap();
    assert_eq!(
        count, 2,
        "2 new members (b, c) despite a appearing twice"
    );
}

#[test]
fn test_zrangebyscore_exclusive_bounds() {
    // Redis: ZRANGEBYSCORE key (1 (5 should exclude 1 and 5
    let db = Db::open_memory().unwrap();
    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
            ZMember::new(4.0, "d"),
            ZMember::new(5.0, "e"),
        ],
    )
    .unwrap();

    // Exclusive min: (1 should exclude score 1.0
    let members = db
        .zrangebyscore_ex("myzset", 1.0, false, 5.0, true, None, None)
        .unwrap();
    let names: Vec<&[u8]> = members.iter().map(|m| m.member.as_slice()).collect();
    assert_eq!(names, vec![b"b", b"c", b"d", b"e"]);

    // Exclusive max: 5) should exclude score 5.0
    let members = db
        .zrangebyscore_ex("myzset", 1.0, true, 5.0, false, None, None)
        .unwrap();
    let names: Vec<&[u8]> = members.iter().map(|m| m.member.as_slice()).collect();
    assert_eq!(names, vec![b"a", b"b", b"c", b"d"]);

    // Both exclusive: (1 (5
    let members = db
        .zrangebyscore_ex("myzset", 1.0, false, 5.0, false, None, None)
        .unwrap();
    let names: Vec<&[u8]> = members.iter().map(|m| m.member.as_slice()).collect();
    assert_eq!(names, vec![b"b", b"c", b"d"]);
}

#[test]
fn test_zcount_exclusive_bounds() {
    let db = Db::open_memory().unwrap();
    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
            ZMember::new(4.0, "d"),
            ZMember::new(5.0, "e"),
        ],
    )
    .unwrap();

    // Inclusive: 5 members
    assert_eq!(db.zcount_ex("myzset", 1.0, true, 5.0, true).unwrap(), 5);

    // Exclusive min: 4 members (exclude 1.0)
    assert_eq!(db.zcount_ex("myzset", 1.0, false, 5.0, true).unwrap(), 4);

    // Exclusive max: 4 members (exclude 5.0)
    assert_eq!(db.zcount_ex("myzset", 1.0, true, 5.0, false).unwrap(), 4);

    // Both exclusive: 3 members
    assert_eq!(db.zcount_ex("myzset", 1.0, false, 5.0, false).unwrap(), 3);
}

#[test]
fn test_zrangebyscore_symmetric_inf() {
    // Redis: both +inf and -inf should work in both min and max positions
    let db = Db::open_memory().unwrap();
    db.zadd(
        "myzset",
        &[
            ZMember::new(1.0, "a"),
            ZMember::new(2.0, "b"),
            ZMember::new(3.0, "c"),
        ],
    )
    .unwrap();

    // +inf as min (should return empty, everything is less)
    let members = db
        .zrangebyscore("myzset", f64::INFINITY, f64::INFINITY, None, None)
        .unwrap();
    assert!(members.is_empty());

    // -inf as max (should return empty, everything is more)
    let members = db
        .zrangebyscore("myzset", f64::NEG_INFINITY, f64::NEG_INFINITY, None, None)
        .unwrap();
    assert!(members.is_empty());

    // -inf to +inf should return everything
    let members = db
        .zrangebyscore("myzset", f64::NEG_INFINITY, f64::INFINITY, None, None)
        .unwrap();
    assert_eq!(members.len(), 3);
}

#[test]
fn test_zadd_with_nx_flag() {
    // Redis: ZADD key NX score member - only add if member doesn't exist
    let db = Db::open_memory().unwrap();

    // First add should succeed
    let count = db.zadd_flags("myzset", &[ZMember::new(1.0, "a")], true, false, false, false, false).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(1.0));

    // NX: should NOT update existing member's score
    let count = db.zadd_flags("myzset", &[ZMember::new(5.0, "a")], true, false, false, false, false).unwrap();
    assert_eq!(count, 0);
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(1.0)); // unchanged

    // NX: should add new member
    let count = db.zadd_flags("myzset", &[ZMember::new(2.0, "b")], true, false, false, false, false).unwrap();
    assert_eq!(count, 1);
}

#[test]
fn test_zadd_with_xx_flag() {
    // Redis: ZADD key XX score member - only update if member exists
    let db = Db::open_memory().unwrap();
    db.zadd("myzset", &[ZMember::new(1.0, "a")]).unwrap();

    // XX: should update existing member's score
    let count = db.zadd_flags("myzset", &[ZMember::new(5.0, "a")], false, true, false, false, false).unwrap();
    assert_eq!(count, 0); // 0 new members added
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(5.0)); // updated

    // XX: should NOT add new member
    let count = db.zadd_flags("myzset", &[ZMember::new(2.0, "b")], false, true, false, false, false).unwrap();
    assert_eq!(count, 0);
    assert_eq!(db.zscore("myzset", b"b").unwrap(), None); // not added
}

#[test]
fn test_zadd_with_gt_flag() {
    // Redis: ZADD key GT score member - only update if new score > old
    let db = Db::open_memory().unwrap();
    db.zadd("myzset", &[ZMember::new(5.0, "a")]).unwrap();

    // GT: higher score should update
    let _count = db.zadd_flags("myzset", &[ZMember::new(10.0, "a")], false, false, true, false, false).unwrap();
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(10.0));

    // GT: lower score should NOT update
    let _count = db.zadd_flags("myzset", &[ZMember::new(3.0, "a")], false, false, true, false, false).unwrap();
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(10.0)); // unchanged

    // GT: new member should still be added
    let count = db.zadd_flags("myzset", &[ZMember::new(1.0, "b")], false, false, true, false, false).unwrap();
    assert_eq!(count, 1);
}

#[test]
fn test_zadd_with_lt_flag() {
    // Redis: ZADD key LT score member - only update if new score < old
    let db = Db::open_memory().unwrap();
    db.zadd("myzset", &[ZMember::new(5.0, "a")]).unwrap();

    // LT: lower score should update
    db.zadd_flags("myzset", &[ZMember::new(1.0, "a")], false, false, false, true, false).unwrap();
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(1.0));

    // LT: higher score should NOT update
    db.zadd_flags("myzset", &[ZMember::new(10.0, "a")], false, false, false, true, false).unwrap();
    assert_eq!(db.zscore("myzset", b"a").unwrap(), Some(1.0)); // unchanged
}

#[test]
fn test_zadd_with_ch_flag() {
    // Redis: ZADD key CH score member - return count of changed members (added + updated)
    let db = Db::open_memory().unwrap();
    db.zadd("myzset", &[ZMember::new(1.0, "a")]).unwrap();

    // CH: updating score should be counted as changed
    let count = db.zadd_flags(
        "myzset",
        &[ZMember::new(5.0, "a"), ZMember::new(2.0, "b")],
        false, false, false, false, true,
    ).unwrap();
    assert_eq!(count, 2, "1 updated + 1 added = 2 changed");

    // CH: no change means 0
    let count = db.zadd_flags(
        "myzset",
        &[ZMember::new(5.0, "a")],
        false, false, false, false, true,
    ).unwrap();
    assert_eq!(count, 0, "same score = no change");
}

