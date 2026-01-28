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

