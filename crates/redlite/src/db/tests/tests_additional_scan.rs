use crate::db::*;
use std::collections::HashSet;
// --- HSCAN, SSCAN, ZSCAN tests ---

#[test]
fn test_hscan_basic() {
    let db = Db::open_memory().unwrap();

    // Create hash with multiple fields
    for i in 0..25 {
        db.hset("myhash", &[(&format!("field{:02}", i), b"value")]).unwrap();
    }

    // First scan - keyset pagination uses string cursors
    let (cursor, pairs) = db.hscan("myhash", "0", None, 10).unwrap();
    assert_eq!(pairs.len(), 10);
    assert_ne!(cursor, "0"); // Not done yet

    // Continue scanning
    let (cursor2, pairs2) = db.hscan("myhash", &cursor, None, 10).unwrap();
    assert_eq!(pairs2.len(), 10);

    // Final scan
    let (cursor3, pairs3) = db.hscan("myhash", &cursor2, None, 10).unwrap();
    assert_eq!(pairs3.len(), 5);
    assert_eq!(cursor3, "0"); // Done
}

#[test]
fn test_hscan_match() {
    let db = Db::open_memory().unwrap();

    db.hset("myhash", &[
        ("user:name", b"alice"),
        ("user:email", b"alice@example.com"),
        ("other:data", b"stuff"),
    ]).unwrap();

    let (_, pairs) = db.hscan("myhash", "0", Some("user:*"), 100).unwrap();
    assert_eq!(pairs.len(), 2);
    assert!(pairs.iter().any(|(f, _)| f == "user:name"));
    assert!(pairs.iter().any(|(f, _)| f == "user:email"));
}

#[test]
fn test_hscan_empty() {
    let db = Db::open_memory().unwrap();

    // Non-existent key
    let (cursor, pairs) = db.hscan("nokey", "0", None, 10).unwrap();
    assert_eq!(cursor, "0");
    assert!(pairs.is_empty());
}

#[test]
fn test_hscan_wrong_type() {
    let db = Db::open_memory().unwrap();
    db.set("string_key", b"value", None).unwrap();

    let result = db.hscan("string_key", "0", None, 10);
    assert!(matches!(result, Err(KvError::WrongType)));
}

#[test]
fn test_sscan_basic() {
    let db = Db::open_memory().unwrap();

    // Create set with multiple members
    let members: Vec<&[u8]> = (0..25).map(|i| {
        // Use static strings for the test
        match i {
            0 => b"member00".as_slice(), 1 => b"member01".as_slice(),
            2 => b"member02".as_slice(), 3 => b"member03".as_slice(),
            4 => b"member04".as_slice(), 5 => b"member05".as_slice(),
            6 => b"member06".as_slice(), 7 => b"member07".as_slice(),
            8 => b"member08".as_slice(), 9 => b"member09".as_slice(),
            10 => b"member10".as_slice(), 11 => b"member11".as_slice(),
            12 => b"member12".as_slice(), 13 => b"member13".as_slice(),
            14 => b"member14".as_slice(), 15 => b"member15".as_slice(),
            16 => b"member16".as_slice(), 17 => b"member17".as_slice(),
            18 => b"member18".as_slice(), 19 => b"member19".as_slice(),
            20 => b"member20".as_slice(), 21 => b"member21".as_slice(),
            22 => b"member22".as_slice(), 23 => b"member23".as_slice(),
            24 => b"member24".as_slice(), _ => unreachable!(),
        }
    }).collect();
    db.sadd("myset", &members).unwrap();

    // First scan - keyset pagination uses string cursors
    let (cursor, members) = db.sscan("myset", "0", None, 10).unwrap();
    assert_eq!(members.len(), 10);
    assert_ne!(cursor, "0"); // Not done yet

    // Continue scanning
    let (cursor2, members2) = db.sscan("myset", &cursor, None, 10).unwrap();
    assert_eq!(members2.len(), 10);

    // Final scan
    let (cursor3, members3) = db.sscan("myset", &cursor2, None, 10).unwrap();
    assert_eq!(members3.len(), 5);
    assert_eq!(cursor3, "0"); // Done
}

#[test]
fn test_sscan_match() {
    let db = Db::open_memory().unwrap();

    db.sadd("myset", &[b"user:alice".as_slice(), b"user:bob", b"other:data"]).unwrap();

    let (_, members) = db.sscan("myset", "0", Some("user:*"), 100).unwrap();
    assert_eq!(members.len(), 2);
    assert!(members.contains(&b"user:alice".to_vec()));
    assert!(members.contains(&b"user:bob".to_vec()));
}

#[test]
fn test_sscan_empty() {
    let db = Db::open_memory().unwrap();

    let (cursor, members) = db.sscan("nokey", "0", None, 10).unwrap();
    assert_eq!(cursor, "0");
    assert!(members.is_empty());
}

#[test]
fn test_sscan_wrong_type() {
    let db = Db::open_memory().unwrap();
    db.set("string_key", b"value", None).unwrap();

    let result = db.sscan("string_key", "0", None, 10);
    assert!(matches!(result, Err(KvError::WrongType)));
}

#[test]
fn test_zscan_basic() {
    let db = Db::open_memory().unwrap();

    // Create zset with multiple members
    let members: Vec<ZMember> = (0..25).map(|i| {
        ZMember::new(i as f64, format!("member{:02}", i).into_bytes())
    }).collect();
    db.zadd("myzset", &members).unwrap();

    // First scan
    let (cursor, pairs) = db.zscan("myzset", "0", None, 10).unwrap();
    assert_eq!(pairs.len(), 10);
    assert!(cursor != "0");

    // Continue scanning
    let (cursor2, pairs2) = db.zscan("myzset", &cursor, None, 10).unwrap();
    assert_eq!(pairs2.len(), 10);

    // Final scan
    let (cursor3, pairs3) = db.zscan("myzset", &cursor2, None, 10).unwrap();
    assert_eq!(pairs3.len(), 5);
    assert_eq!(cursor3, "0"); // Done
}

#[test]
fn test_zscan_match() {
    let db = Db::open_memory().unwrap();

    db.zadd("myzset", &[
        ZMember::new(1.0, b"user:alice".to_vec()),
        ZMember::new(2.0, b"user:bob".to_vec()),
        ZMember::new(3.0, b"other:data".to_vec()),
    ]).unwrap();

    let (_, pairs) = db.zscan("myzset", "0", Some("user:*"), 100).unwrap();
    assert_eq!(pairs.len(), 2);
    assert!(pairs.iter().any(|(m, _)| m == b"user:alice"));
    assert!(pairs.iter().any(|(m, _)| m == b"user:bob"));
}

#[test]
fn test_zscan_empty() {
    let db = Db::open_memory().unwrap();

    let (cursor, pairs) = db.zscan("nokey", "0", None, 10).unwrap();
    assert_eq!(cursor, "0");
    assert!(pairs.is_empty());
}

#[test]
fn test_zscan_wrong_type() {
    let db = Db::open_memory().unwrap();
    db.set("string_key", b"value", None).unwrap();

    let result = db.zscan("string_key", "0", None, 10);
    assert!(matches!(result, Err(KvError::WrongType)));
}

#[test]
fn test_zscan_returns_scores() {
    let db = Db::open_memory().unwrap();

    db.zadd("myzset", &[
        ZMember::new(1.5, b"a".to_vec()),
        ZMember::new(2.5, b"b".to_vec()),
        ZMember::new(3.5, b"c".to_vec()),
    ]).unwrap();

    let (_, pairs) = db.zscan("myzset", "0", None, 10).unwrap();
    assert_eq!(pairs.len(), 3);

    // Verify scores are returned correctly
    let scores: HashSet<_> = pairs.iter().map(|(m, s)| (m.clone(), (*s * 10.0) as i64)).collect();
    assert!(scores.contains(&(b"a".to_vec(), 15)));
    assert!(scores.contains(&(b"b".to_vec(), 25)));
    assert!(scores.contains(&(b"c".to_vec(), 35)));
}

// --- Regression tests: SCAN cursors must be valid integers (not base64) ---

#[test]
fn test_scan_cursor_is_integer() {
    let db = Db::open_memory().unwrap();
    for i in 0..15 {
        db.set(&format!("key{:02}", i), b"v", None).unwrap();
    }

    let (cursor, _) = db.scan("0", None, 5, None).unwrap();
    assert_ne!(cursor, "0");
    // Cursor must be a valid integer (not base64)
    let parsed: i64 = cursor.parse().expect("SCAN cursor should be a valid integer");
    assert!(parsed > 0, "SCAN cursor should be positive integer");
}

#[test]
fn test_hscan_cursor_is_integer() {
    let db = Db::open_memory().unwrap();
    for i in 0..15 {
        db.hset("h", &[(&format!("f{:02}", i), b"v")]).unwrap();
    }

    let (cursor, _) = db.hscan("h", "0", None, 5).unwrap();
    assert_ne!(cursor, "0");
    let parsed: i64 = cursor.parse().expect("HSCAN cursor should be a valid integer");
    assert!(parsed > 0);
}

#[test]
fn test_sscan_cursor_is_integer() {
    let db = Db::open_memory().unwrap();
    let members: Vec<&[u8]> = (0..15).map(|i| match i {
        0 => b"m00".as_slice(), 1 => b"m01".as_slice(), 2 => b"m02".as_slice(),
        3 => b"m03".as_slice(), 4 => b"m04".as_slice(), 5 => b"m05".as_slice(),
        6 => b"m06".as_slice(), 7 => b"m07".as_slice(), 8 => b"m08".as_slice(),
        9 => b"m09".as_slice(), 10 => b"m10".as_slice(), 11 => b"m11".as_slice(),
        12 => b"m12".as_slice(), 13 => b"m13".as_slice(), 14 => b"m14".as_slice(),
        _ => unreachable!(),
    }).collect();
    db.sadd("s", &members).unwrap();

    let (cursor, _) = db.sscan("s", "0", None, 5).unwrap();
    assert_ne!(cursor, "0");
    let parsed: i64 = cursor.parse().expect("SSCAN cursor should be a valid integer");
    assert!(parsed > 0);
}

#[test]
fn test_zscan_cursor_is_integer() {
    let db = Db::open_memory().unwrap();
    let members: Vec<ZMember> = (0..15).map(|i| {
        ZMember::new(i as f64, format!("m{:02}", i).into_bytes())
    }).collect();
    db.zadd("z", &members).unwrap();

    let (cursor, _) = db.zscan("z", "0", None, 5).unwrap();
    assert_ne!(cursor, "0");
    let parsed: i64 = cursor.parse().expect("ZSCAN cursor should be a valid integer");
    assert!(parsed > 0);
}

#[test]
fn test_scan_full_iteration_no_duplicates() {
    let db = Db::open_memory().unwrap();
    for i in 0..30 {
        db.set(&format!("key{:02}", i), b"v", None).unwrap();
    }

    let mut all_keys = HashSet::new();
    let mut cursor = "0".to_string();
    loop {
        let (next, keys) = db.scan(&cursor, None, 7, None).unwrap();
        for k in &keys {
            assert!(all_keys.insert(k.clone()), "Duplicate key in SCAN: {}", k);
        }
        cursor = next;
        if cursor == "0" { break; }
    }
    assert_eq!(all_keys.len(), 30, "SCAN should return all 30 keys");
}

