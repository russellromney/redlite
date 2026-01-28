use crate::db::*;
use crate::types::ListDirection;
// --- Session 26: Additional Command Tests ---

#[test]
fn test_getex_with_ex() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Get with EX option
    let result = db
        .getex("key", Some(GetExOption::Ex(10)))
        .unwrap();
    assert_eq!(result, Some(b"value".to_vec()));

    // Check TTL was set
    let ttl = db.ttl("key").unwrap();
    assert!(ttl >= 9 && ttl <= 10);
}

#[test]
fn test_getex_with_px() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Get with PX option
    let result = db
        .getex("key", Some(GetExOption::Px(5000)))
        .unwrap();
    assert_eq!(result, Some(b"value".to_vec()));

    // Check TTL was set
    let pttl = db.pttl("key").unwrap();
    assert!(pttl >= 4900 && pttl <= 5000);
}

#[test]
fn test_getex_with_persist() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", Some(Duration::from_secs(60))).unwrap();

    // Get with PERSIST option
    let result = db
        .getex("key", Some(GetExOption::Persist))
        .unwrap();
    assert_eq!(result, Some(b"value".to_vec()));

    // Check TTL was removed
    let ttl = db.ttl("key").unwrap();
    assert_eq!(ttl, -1);
}

#[test]
fn test_getex_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.getex("nonexistent", None).unwrap();
    assert_eq!(result, None);
}

#[test]
fn test_getdel() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Get and delete
    let result = db.getdel("key").unwrap();
    assert_eq!(result, Some(b"value".to_vec()));

    // Verify deleted
    let result = db.get("key").unwrap();
    assert_eq!(result, None);
}

#[test]
fn test_getdel_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.getdel("nonexistent").unwrap();
    assert_eq!(result, None);
}

#[test]
fn test_setex() {
    let db = Db::open_memory().unwrap();
    db.setex("key", 10, b"value").unwrap();

    let value = db.get("key").unwrap();
    assert_eq!(value, Some(b"value".to_vec()));

    let ttl = db.ttl("key").unwrap();
    assert!(ttl >= 9 && ttl <= 10);
}

#[test]
fn test_setex_invalid_time() {
    let db = Db::open_memory().unwrap();
    let result = db.setex("key", 0, b"value");
    assert!(matches!(result, Err(KvError::InvalidExpireTime)));

    let result = db.setex("key", -1, b"value");
    assert!(matches!(result, Err(KvError::InvalidExpireTime)));
}

#[test]
fn test_psetex() {
    let db = Db::open_memory().unwrap();
    db.psetex("key", 5000, b"value").unwrap();

    let value = db.get("key").unwrap();
    assert_eq!(value, Some(b"value".to_vec()));

    let pttl = db.pttl("key").unwrap();
    assert!(pttl >= 4900 && pttl <= 5000);
}

#[test]
fn test_psetex_invalid_time() {
    let db = Db::open_memory().unwrap();
    let result = db.psetex("key", 0, b"value");
    assert!(matches!(result, Err(KvError::InvalidExpireTime)));
}

#[test]
fn test_persist() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", Some(Duration::from_secs(60))).unwrap();

    // Verify TTL exists
    let ttl = db.ttl("key").unwrap();
    assert!(ttl > 0);

    // Persist
    let result = db.persist("key").unwrap();
    assert!(result);

    // Verify TTL removed
    let ttl = db.ttl("key").unwrap();
    assert_eq!(ttl, -1);
}

#[test]
fn test_persist_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.persist("nonexistent").unwrap();
    assert!(!result);
}

#[test]
fn test_pexpire() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    let result = db.pexpire("key", 5000).unwrap();
    assert!(result);

    let pttl = db.pttl("key").unwrap();
    assert!(pttl >= 4900 && pttl <= 5000);
}

#[test]
fn test_expireat() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Set expiration 60 seconds in the future
    let future_ts = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() + 60) as i64;

    let result = db.expireat("key", future_ts).unwrap();
    assert!(result);

    let ttl = db.ttl("key").unwrap();
    assert!(ttl >= 58 && ttl <= 60);
}

#[test]
fn test_pexpireat() {
    let db = Db::open_memory().unwrap();
    db.set("key", b"value", None).unwrap();

    // Set expiration 60 seconds in the future (in ms)
    let future_ts = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() + 60000) as i64;

    let result = db.pexpireat("key", future_ts).unwrap();
    assert!(result);

    let pttl = db.pttl("key").unwrap();
    assert!(pttl >= 59000 && pttl <= 60000);
}

#[test]
fn test_rename() {
    let db = Db::open_memory().unwrap();
    db.set("oldkey", b"value", None).unwrap();

    db.rename("oldkey", "newkey").unwrap();

    // Old key should not exist
    let old = db.get("oldkey").unwrap();
    assert_eq!(old, None);

    // New key should have the value
    let new = db.get("newkey").unwrap();
    assert_eq!(new, Some(b"value".to_vec()));
}

#[test]
fn test_rename_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.rename("nonexistent", "newkey");
    assert!(matches!(result, Err(KvError::NoSuchKey)));
}

#[test]
fn test_rename_overwrites_dest() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"src_value", None).unwrap();
    db.set("dest", b"dest_value", None).unwrap();

    db.rename("src", "dest").unwrap();

    // Dest should have src's value
    let value = db.get("dest").unwrap();
    assert_eq!(value, Some(b"src_value".to_vec()));

    // Src should not exist
    let src = db.get("src").unwrap();
    assert_eq!(src, None);
}

#[test]
fn test_renamenx() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"value", None).unwrap();

    let result = db.renamenx("src", "dest").unwrap();
    assert!(result);

    // Src should not exist
    let src = db.get("src").unwrap();
    assert_eq!(src, None);

    // Dest should have the value
    let dest = db.get("dest").unwrap();
    assert_eq!(dest, Some(b"value".to_vec()));
}

#[test]
fn test_renamenx_dest_exists() {
    let db = Db::open_memory().unwrap();
    db.set("src", b"src_value", None).unwrap();
    db.set("dest", b"dest_value", None).unwrap();

    let result = db.renamenx("src", "dest").unwrap();
    assert!(!result);

    // Both keys should still exist with original values
    let src = db.get("src").unwrap();
    assert_eq!(src, Some(b"src_value".to_vec()));

    let dest = db.get("dest").unwrap();
    assert_eq!(dest, Some(b"dest_value".to_vec()));
}

#[test]
fn test_renamenx_nonexistent() {
    let db = Db::open_memory().unwrap();
    let result = db.renamenx("nonexistent", "dest");
    assert!(matches!(result, Err(KvError::NoSuchKey)));
}

// --- List command tests ---

#[test]
fn test_lpushx_exists() {
    let db = Db::open_memory().unwrap();
    // Create list first
    db.lpush("mylist", &[b"initial"]).unwrap();

    // LPUSHX should work
    let len = db.lpushx("mylist", &[b"new1", b"new2"]).unwrap();
    assert_eq!(len, 3);

    // Verify order
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"new2".to_vec(), b"new1".to_vec(), b"initial".to_vec()]);
}

#[test]
fn test_lpushx_not_exists() {
    let db = Db::open_memory().unwrap();
    // LPUSHX on non-existent key should return 0
    let len = db.lpushx("nonexistent", &[b"value"]).unwrap();
    assert_eq!(len, 0);

    // List should not have been created
    let exists = db.exists(&["nonexistent"]).unwrap();
    assert_eq!(exists, 0);
}

#[test]
fn test_rpushx_exists() {
    let db = Db::open_memory().unwrap();
    // Create list first
    db.rpush("mylist", &[b"initial"]).unwrap();

    // RPUSHX should work
    let len = db.rpushx("mylist", &[b"new1", b"new2"]).unwrap();
    assert_eq!(len, 3);

    // Verify order
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"initial".to_vec(), b"new1".to_vec(), b"new2".to_vec()]);
}

#[test]
fn test_rpushx_not_exists() {
    let db = Db::open_memory().unwrap();
    // RPUSHX on non-existent key should return 0
    let len = db.rpushx("nonexistent", &[b"value"]).unwrap();
    assert_eq!(len, 0);
}

#[test]
fn test_lpos_basic() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"c", b"d", b"c", b"e"]).unwrap();

    // Find first occurrence of 'c'
    let positions = db.lpos("mylist", b"c", None, None, None).unwrap();
    assert_eq!(positions, vec![2]);
}

#[test]
fn test_lpos_not_found() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();

    let positions = db.lpos("mylist", b"z", None, None, None).unwrap();
    assert!(positions.is_empty());
}

#[test]
fn test_lpos_with_count() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"c", b"d", b"c", b"e", b"c"]).unwrap();

    // Find all occurrences of 'c'
    let positions = db.lpos("mylist", b"c", None, Some(0), None).unwrap();
    assert_eq!(positions, vec![2, 4, 6]);

    // Find first 2 occurrences
    let positions = db.lpos("mylist", b"c", None, Some(2), None).unwrap();
    assert_eq!(positions, vec![2, 4]);
}

#[test]
fn test_lpos_nonexistent_list() {
    let db = Db::open_memory().unwrap();
    let positions = db.lpos("nonexistent", b"value", None, None, None).unwrap();
    assert!(positions.is_empty());
}

#[test]
fn test_lmove_left_right() {
    let db = Db::open_memory().unwrap();
    db.rpush("src", &[b"a", b"b", b"c"]).unwrap();

    // Move from left of src to right of dest
    let result = db.lmove("src", "dest", ListDirection::Left, ListDirection::Right).unwrap();
    assert_eq!(result, Some(b"a".to_vec()));

    // Check src
    let src_items = db.lrange("src", 0, -1).unwrap();
    assert_eq!(src_items, vec![b"b".to_vec(), b"c".to_vec()]);

    // Check dest
    let dest_items = db.lrange("dest", 0, -1).unwrap();
    assert_eq!(dest_items, vec![b"a".to_vec()]);
}

#[test]
fn test_lmove_right_left() {
    let db = Db::open_memory().unwrap();
    db.rpush("src", &[b"a", b"b", b"c"]).unwrap();

    // Move from right of src to left of dest
    let result = db.lmove("src", "dest", ListDirection::Right, ListDirection::Left).unwrap();
    assert_eq!(result, Some(b"c".to_vec()));

    // Check src
    let src_items = db.lrange("src", 0, -1).unwrap();
    assert_eq!(src_items, vec![b"a".to_vec(), b"b".to_vec()]);

    // Check dest
    let dest_items = db.lrange("dest", 0, -1).unwrap();
    assert_eq!(dest_items, vec![b"c".to_vec()]);
}

#[test]
fn test_lmove_empty_source() {
    let db = Db::open_memory().unwrap();

    // Try to move from empty list
    let result = db.lmove("empty", "dest", ListDirection::Left, ListDirection::Right).unwrap();
    assert_eq!(result, None);
}

#[test]
fn test_lmove_same_list() {
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();

    // Rotate - move from right to left (same list)
    let result = db.lmove("mylist", "mylist", ListDirection::Right, ListDirection::Left).unwrap();
    assert_eq!(result, Some(b"c".to_vec()));

    // Check list is rotated
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"c".to_vec(), b"a".to_vec(), b"b".to_vec()]);
}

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

    // Verify scores are returned correctly (ordered by score)
    assert_eq!(pairs[0], (b"a".to_vec(), 1.5));
    assert_eq!(pairs[1], (b"b".to_vec(), 2.5));
    assert_eq!(pairs[2], (b"c".to_vec(), 3.5));
}

// --- Bitmap operations tests ---

#[test]
fn test_setbit_getbit_basic() {
    let db = Db::open_memory().unwrap();

    // Set bit at offset 7 (last bit of first byte)
    let old = db.setbit("mykey", 7, true).unwrap();
    assert_eq!(old, 0); // Was 0

    // Get it back
    assert_eq!(db.getbit("mykey", 7).unwrap(), 1);

    // Set bit at offset 0 (first bit of first byte)
    let old = db.setbit("mykey", 0, true).unwrap();
    assert_eq!(old, 0);
    assert_eq!(db.getbit("mykey", 0).unwrap(), 1);

    // Clear bit at offset 7
    let old = db.setbit("mykey", 7, false).unwrap();
    assert_eq!(old, 1); // Was 1
    assert_eq!(db.getbit("mykey", 7).unwrap(), 0);
}

#[test]
fn test_setbit_expands_string() {
    let db = Db::open_memory().unwrap();

    // Set bit at offset 100 (byte 12)
    db.setbit("mykey", 100, true).unwrap();

    // String should have expanded
    let val = db.get("mykey").unwrap().unwrap();
    assert_eq!(val.len(), 13); // 0-12 = 13 bytes

    // Bit should be set
    assert_eq!(db.getbit("mykey", 100).unwrap(), 1);

    // Other bits should be 0
    assert_eq!(db.getbit("mykey", 0).unwrap(), 0);
    assert_eq!(db.getbit("mykey", 99).unwrap(), 0);
    assert_eq!(db.getbit("mykey", 101).unwrap(), 0);
}

#[test]
fn test_getbit_nonexistent() {
    let db = Db::open_memory().unwrap();

    // Nonexistent key returns 0
    assert_eq!(db.getbit("nokey", 0).unwrap(), 0);
    assert_eq!(db.getbit("nokey", 1000).unwrap(), 0);
}

#[test]
fn test_getbit_beyond_length() {
    let db = Db::open_memory().unwrap();

    db.set("mykey", b"a", None).unwrap(); // 1 byte

    // Bit beyond string length returns 0
    assert_eq!(db.getbit("mykey", 100).unwrap(), 0);
}

#[test]
fn test_bitcount_basic() {
    let db = Db::open_memory().unwrap();

    // "foobar" in binary has specific number of 1 bits
    db.set("mykey", b"foobar", None).unwrap();
    let count = db.bitcount("mykey", None, None).unwrap();
    assert_eq!(count, 26); // f=4, o=6, o=6, b=3, a=3, r=4 = 26

    // Count in range
    let count = db.bitcount("mykey", Some(0), Some(0)).unwrap();
    assert_eq!(count, 4); // 'f' has 4 bits set

    // Count in range (byte 1)
    let count = db.bitcount("mykey", Some(1), Some(1)).unwrap();
    assert_eq!(count, 6); // 'o' has 6 bits set
}

#[test]
fn test_bitcount_negative_indices() {
    let db = Db::open_memory().unwrap();

    db.set("mykey", b"foobar", None).unwrap();

    // Last byte
    let count = db.bitcount("mykey", Some(-1), Some(-1)).unwrap();
    assert_eq!(count, 4); // 'r' has 4 bits set

    // Last two bytes
    let count = db.bitcount("mykey", Some(-2), Some(-1)).unwrap();
    assert_eq!(count, 7); // 'a' + 'r' = 3 + 4 = 7
}

#[test]
fn test_bitcount_nonexistent() {
    let db = Db::open_memory().unwrap();
    assert_eq!(db.bitcount("nokey", None, None).unwrap(), 0);
}

#[test]
fn test_bitop_and() {
    let db = Db::open_memory().unwrap();

    db.set("key1", &[0xFF, 0xF0], None).unwrap();
    db.set("key2", &[0x0F, 0xFF], None).unwrap();

    let len = db.bitop("AND", "dest", &["key1", "key2"]).unwrap();
    assert_eq!(len, 2);

    let result = db.get("dest").unwrap().unwrap();
    assert_eq!(result, vec![0x0F, 0xF0]);
}

#[test]
fn test_bitop_or() {
    let db = Db::open_memory().unwrap();

    db.set("key1", &[0xF0, 0x00], None).unwrap();
    db.set("key2", &[0x0F, 0x0F], None).unwrap();

    let len = db.bitop("OR", "dest", &["key1", "key2"]).unwrap();
    assert_eq!(len, 2);

    let result = db.get("dest").unwrap().unwrap();
    assert_eq!(result, vec![0xFF, 0x0F]);
}

#[test]
fn test_bitop_xor() {
    let db = Db::open_memory().unwrap();

    db.set("key1", &[0xFF, 0x00], None).unwrap();
    db.set("key2", &[0x0F, 0x0F], None).unwrap();

    let len = db.bitop("XOR", "dest", &["key1", "key2"]).unwrap();
    assert_eq!(len, 2);

    let result = db.get("dest").unwrap().unwrap();
    assert_eq!(result, vec![0xF0, 0x0F]);
}

#[test]
fn test_bitop_not() {
    let db = Db::open_memory().unwrap();

    db.set("key1", &[0x00, 0xFF], None).unwrap();

    let len = db.bitop("NOT", "dest", &["key1"]).unwrap();
    assert_eq!(len, 2);

    let result = db.get("dest").unwrap().unwrap();
    assert_eq!(result, vec![0xFF, 0x00]);
}

#[test]
fn test_bitop_different_lengths() {
    let db = Db::open_memory().unwrap();

    db.set("key1", &[0xFF, 0xFF, 0xFF], None).unwrap();
    db.set("key2", &[0x0F], None).unwrap();

    let len = db.bitop("AND", "dest", &["key1", "key2"]).unwrap();
    assert_eq!(len, 3);

    let result = db.get("dest").unwrap().unwrap();
    // key2 is padded with zeros for AND
    assert_eq!(result, vec![0x0F, 0x00, 0x00]);
}

#[test]
fn test_bitop_nonexistent_keys() {
    let db = Db::open_memory().unwrap();

    db.set("key1", &[0xFF], None).unwrap();

    // Nonexistent key treated as empty (zeros)
    let len = db.bitop("AND", "dest", &["key1", "nokey"]).unwrap();
    assert_eq!(len, 1);

    let result = db.get("dest").unwrap().unwrap();
    assert_eq!(result, vec![0x00]); // AND with zeros = zeros
}

// --- ZINTERSTORE and ZUNIONSTORE tests ---

#[test]
fn test_zinterstore_basic() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[
        ZMember::new(1.0, b"a".to_vec()),
        ZMember::new(2.0, b"b".to_vec()),
        ZMember::new(3.0, b"c".to_vec()),
    ]).unwrap();

    db.zadd("zset2", &[
        ZMember::new(10.0, b"b".to_vec()),
        ZMember::new(20.0, b"c".to_vec()),
        ZMember::new(30.0, b"d".to_vec()),
    ]).unwrap();

    // Intersection: b and c are in both
    let count = db.zinterstore("dest", &["zset1", "zset2"], None, None).unwrap();
    assert_eq!(count, 2);

    // Scores are summed by default
    assert_eq!(db.zscore("dest", b"b").unwrap(), Some(12.0)); // 2 + 10
    assert_eq!(db.zscore("dest", b"c").unwrap(), Some(23.0)); // 3 + 20
    assert!(db.zscore("dest", b"a").unwrap().is_none());
    assert!(db.zscore("dest", b"d").unwrap().is_none());
}

#[test]
fn test_zinterstore_with_weights() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[
        ZMember::new(1.0, b"a".to_vec()),
        ZMember::new(2.0, b"b".to_vec()),
    ]).unwrap();

    db.zadd("zset2", &[
        ZMember::new(10.0, b"a".to_vec()),
        ZMember::new(20.0, b"b".to_vec()),
    ]).unwrap();

    let count = db.zinterstore("dest", &["zset1", "zset2"], Some(&[2.0, 3.0]), None).unwrap();
    assert_eq!(count, 2);

    // Weighted scores: a = 1*2 + 10*3 = 32, b = 2*2 + 20*3 = 64
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(32.0));
    assert_eq!(db.zscore("dest", b"b").unwrap(), Some(64.0));
}

#[test]
fn test_zinterstore_aggregate_min() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(5.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(10.0, b"a".to_vec())]).unwrap();

    let count = db.zinterstore("dest", &["zset1", "zset2"], None, Some("MIN")).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(5.0));
}

#[test]
fn test_zinterstore_aggregate_max() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(5.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(10.0, b"a".to_vec())]).unwrap();

    let count = db.zinterstore("dest", &["zset1", "zset2"], None, Some("MAX")).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(10.0));
}

#[test]
fn test_zinterstore_empty_result() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(1.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(1.0, b"b".to_vec())]).unwrap();

    // No common members
    let count = db.zinterstore("dest", &["zset1", "zset2"], None, None).unwrap();
    assert_eq!(count, 0);
}

#[test]
fn test_zunionstore_basic() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[
        ZMember::new(1.0, b"a".to_vec()),
        ZMember::new(2.0, b"b".to_vec()),
    ]).unwrap();

    db.zadd("zset2", &[
        ZMember::new(10.0, b"b".to_vec()),
        ZMember::new(20.0, b"c".to_vec()),
    ]).unwrap();

    // Union: a, b, c
    let count = db.zunionstore("dest", &["zset1", "zset2"], None, None).unwrap();
    assert_eq!(count, 3);

    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(1.0));
    assert_eq!(db.zscore("dest", b"b").unwrap(), Some(12.0)); // 2 + 10
    assert_eq!(db.zscore("dest", b"c").unwrap(), Some(20.0));
}

#[test]
fn test_zunionstore_with_weights() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(1.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(2.0, b"a".to_vec())]).unwrap();

    let count = db.zunionstore("dest", &["zset1", "zset2"], Some(&[2.0, 3.0]), None).unwrap();
    assert_eq!(count, 1);

    // Weighted: 1*2 + 2*3 = 8
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(8.0));
}

#[test]
fn test_zunionstore_aggregate_min() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(5.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(10.0, b"a".to_vec())]).unwrap();

    let count = db.zunionstore("dest", &["zset1", "zset2"], None, Some("MIN")).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(5.0));
}

#[test]
fn test_zunionstore_aggregate_max() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(5.0, b"a".to_vec())]).unwrap();
    db.zadd("zset2", &[ZMember::new(10.0, b"a".to_vec())]).unwrap();

    let count = db.zunionstore("dest", &["zset1", "zset2"], None, Some("MAX")).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(10.0));
}

#[test]
fn test_zunionstore_nonexistent_keys() {
    let db = Db::open_memory().unwrap();

    db.zadd("zset1", &[ZMember::new(1.0, b"a".to_vec())]).unwrap();

    // Union with nonexistent key
    let count = db.zunionstore("dest", &["zset1", "nokey"], None, None).unwrap();
    assert_eq!(count, 1);
    assert_eq!(db.zscore("dest", b"a").unwrap(), Some(1.0));
}

// ============================================
// BLPOP / BRPOP Tests (Session 35)
// ============================================

#[tokio::test]
async fn test_blpop_immediate_data() {
    // Data already in list - returns immediately without blocking
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"first", b"second"]).unwrap();

    let result = db.blpop(&["mylist"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "mylist");
    assert_eq!(value, b"first".to_vec());

    // Second pop should get second value
    let result2 = db.blpop(&["mylist"], 1.0).await.unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "mylist");
    assert_eq!(value2, b"second".to_vec());
}

#[tokio::test]
async fn test_blpop_timeout_empty() {
    // Empty list - should timeout and return None
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.blpop(&["emptylist"], 0.2).await.unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    // Should have waited at least ~200ms
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout");
}

#[tokio::test]
async fn test_blpop_multiple_keys() {
    // Multiple keys - first non-empty key wins
    let db = Db::open_memory().unwrap();

    // Only second key has data
    db.rpush("list2", &[b"value2"]).unwrap();

    let result = db.blpop(&["list1", "list2", "list3"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "list2");
    assert_eq!(value, b"value2".to_vec());
}

#[tokio::test]
async fn test_blpop_key_priority() {
    // Keys are checked in order - first key with data wins even if later keys also have data
    let db = Db::open_memory().unwrap();

    db.rpush("high", &[b"high_value"]).unwrap();
    db.rpush("low", &[b"low_value"]).unwrap();

    // Should pop from "high" because it's first in list
    let result = db.blpop(&["high", "low"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "high");
    assert_eq!(value, b"high_value".to_vec());

    // Next pop should get from "low"
    let result2 = db.blpop(&["high", "low"], 1.0).await.unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "low");
    assert_eq!(value2, b"low_value".to_vec());
}

#[tokio::test]
async fn test_blpop_timeout_zero() {
    // timeout=0 means wait forever - test with concurrent push
    let db = Arc::new(Db::open_memory().unwrap());
    let notifier = Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()));
    db.with_notifier(notifier);

    let db_clone = db.clone();

    // Spawn a task that will push after a short delay
    let push_handle = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        db_clone.rpush("waitlist", &[b"pushed_value"]).unwrap();
        db_clone.notify_key("waitlist").await.ok();
    });

    // BLPOP with timeout=0 should wait indefinitely until data arrives
    // We wrap with manual timeout to avoid hanging if test fails
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        db.blpop(&["waitlist"], 0.0)  // Actually use timeout=0 now that overflow is fixed
    ).await;

    push_handle.await.unwrap();

    assert!(result.is_ok(), "Should not timeout");
    let blpop_result = result.unwrap().unwrap();
    assert!(blpop_result.is_some());
    let (key, value) = blpop_result.unwrap();
    assert_eq!(key, "waitlist");
    assert_eq!(value, b"pushed_value".to_vec());
}

#[tokio::test]
async fn test_blpop_binary_data() {
    // Binary data with null bytes and high bytes should work
    let db = Db::open_memory().unwrap();

    let binary_data: &[u8] = &[0x00, 0x01, 0xFF, 0xFE, 0x00, 0x80, 0x7F];
    db.rpush("binlist", &[binary_data]).unwrap();

    let result = db.blpop(&["binlist"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "binlist");
    assert_eq!(value, binary_data.to_vec());
}

#[tokio::test]
async fn test_brpop_immediate_data() {
    // BRPOP pops from right - data already in list returns immediately
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"first", b"second"]).unwrap();

    let result = db.brpop(&["mylist"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "mylist");
    assert_eq!(value, b"second".to_vec()); // BRPOP gets from right

    // Second pop should get first value (which is now at the right)
    let result2 = db.brpop(&["mylist"], 1.0).await.unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "mylist");
    assert_eq!(value2, b"first".to_vec());
}

#[tokio::test]
async fn test_brpop_timeout_empty() {
    // Empty list - should timeout and return None
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.brpop(&["emptylist"], 0.2).await.unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    // Should have waited at least ~200ms
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout");
}

#[tokio::test]
async fn test_blpop_concurrent_push() {
    // Test that BLPOP wakes up when another task pushes
    let db = Arc::new(Db::open_memory().unwrap());
    let notifier = Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()));
    db.with_notifier(notifier);

    let db_clone = db.clone();

    // Spawn a task that will push after a delay
    let push_handle = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        db_clone.rpush("concurrent", &[b"async_value"]).unwrap();
        // Notify the key so BLPOP wakes up
        db_clone.notify_key("concurrent").await.ok();
    });

    let start = std::time::Instant::now();
    let result = db.blpop(&["concurrent"], 2.0).await.unwrap();
    let elapsed = start.elapsed();

    push_handle.await.unwrap();

    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "concurrent");
    assert_eq!(value, b"async_value".to_vec());
    // Should have returned quickly after the push (well before 2s timeout)
    assert!(elapsed.as_millis() < 1000, "Should return soon after push, not wait full timeout");
}

#[tokio::test]
async fn test_blpop_wrong_type() {
    // BLPOP on a non-list key should return WRONGTYPE error (matches Redis)
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("stringkey", b"value", None).unwrap();

    // BLPOP should fail with WRONGTYPE error
    let result = db.blpop(&["stringkey"], 0.1).await;
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("WRONGTYPE") || err.to_string().contains("wrong type"),
        "Expected WRONGTYPE error, got: {}", err
    );
}

#[tokio::test]
async fn test_blpop_nonexistent_key() {
    // BLPOP on a non-existent key should timeout (key is skipped as if empty)
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.blpop(&["doesnt_exist"], 0.2).await.unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout");
}

#[tokio::test]
async fn test_blpop_mixed_keys() {
    // Mix of existing empty, existing with data, and non-existing keys
    let db = Db::open_memory().unwrap();

    // Create an empty list (LPUSH then LPOP)
    db.rpush("emptylist", &[b"temp"]).unwrap();
    db.lpop("emptylist", Some(1)).unwrap();

    // Create a list with data
    db.rpush("hasdata", &[b"real_value"]).unwrap();

    // noexist doesn't exist

    // Should skip emptylist and noexist, return from hasdata
    let result = db.blpop(&["emptylist", "noexist", "hasdata"], 1.0).await.unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "hasdata");
    assert_eq!(value, b"real_value".to_vec());
}

// ============================================
// BLPOP_SYNC / BRPOP_SYNC Tests (Session 35.1)
// ============================================

#[test]
fn test_blpop_sync_immediate_data() {
    // Data already in list - returns immediately without blocking
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"first", b"second"]).unwrap();

    let result = db.blpop_sync(&["mylist"], 1.0).unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "mylist");
    assert_eq!(value, b"first".to_vec());

    // Second pop should get second value
    let result2 = db.blpop_sync(&["mylist"], 1.0).unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "mylist");
    assert_eq!(value2, b"second".to_vec());
}

#[test]
fn test_blpop_sync_timeout() {
    // Empty list - should timeout and return None
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.blpop_sync(&["emptylist"], 0.2).unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    // Should have waited at least ~200ms
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout, elapsed: {:?}", elapsed);
}

#[test]
fn test_blpop_sync_multiprocess() {
    // Test cross-process coordination via shared SQLite file
    // Create a temp file for the database
    let temp_dir = std::env::temp_dir();
    let db_path = temp_dir.join(format!("redlite_multiprocess_test_{}.db", std::process::id()));
    let db_path_str = db_path.to_str().unwrap();

    // Clean up any previous test run
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-shm", db_path_str));
    let _ = std::fs::remove_file(format!("{}-wal", db_path_str));

    // Open db in parent process
    let db = Db::open(db_path_str).unwrap();

    // Spawn child process that will push after a delay
    // Using a simple Rust one-liner via cargo script or direct exec
    // For simplicity, we'll use a thread to simulate the "other process" behavior
    // In a real scenario with separate processes, the SQLite polling will detect changes
    let db_path_clone = db_path.clone();
    let pusher = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        // Open the same db file in a "separate context"
        let db2 = Db::open(db_path_clone.to_str().unwrap()).unwrap();
        db2.rpush("crossproc", &[b"from_other_process"]).unwrap();
    });

    let start = std::time::Instant::now();
    let result = db.blpop_sync(&["crossproc"], 2.0).unwrap();
    let elapsed = start.elapsed();

    pusher.join().unwrap();

    assert!(result.is_some(), "Should have received data from other thread/process");
    let (key, value) = result.unwrap();
    assert_eq!(key, "crossproc");
    assert_eq!(value, b"from_other_process".to_vec());
    // Should have returned after the push (~100ms), not at timeout (2s)
    assert!(elapsed.as_millis() < 1500, "Should return before timeout, elapsed: {:?}", elapsed);

    // Cleanup
    drop(db);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-shm", db_path_str));
    let _ = std::fs::remove_file(format!("{}-wal", db_path_str));
}

#[test]
fn test_brpop_sync_basic() {
    // BRPOP pops from the right (tail) of list
    let db = Db::open_memory().unwrap();
    db.rpush("mylist", &[b"first", b"second", b"third"]).unwrap();

    // BRPOP should get "third" (rightmost)
    let result = db.brpop_sync(&["mylist"], 1.0).unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "mylist");
    assert_eq!(value, b"third".to_vec());

    // Next should get "second"
    let result2 = db.brpop_sync(&["mylist"], 1.0).unwrap();
    assert!(result2.is_some());
    let (key2, value2) = result2.unwrap();
    assert_eq!(key2, "mylist");
    assert_eq!(value2, b"second".to_vec());
}

#[test]
fn test_blpop_sync_multiple_keys() {
    // Multiple keys - first non-empty key wins
    let db = Db::open_memory().unwrap();

    // Only second key has data
    db.rpush("list2", &[b"value2"]).unwrap();

    let result = db.blpop_sync(&["list1", "list2", "list3"], 1.0).unwrap();
    assert!(result.is_some());
    let (key, value) = result.unwrap();
    assert_eq!(key, "list2");
    assert_eq!(value, b"value2".to_vec());
}

#[test]
fn test_blpop_sync_wrong_type() {
    // BLPOP on a non-list key should return WRONGTYPE error
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("stringkey", b"value", None).unwrap();

    // BLPOP should fail with WRONGTYPE error
    let result = db.blpop_sync(&["stringkey"], 0.1);
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("WRONGTYPE") || err.to_string().contains("wrong type"),
        "Expected WRONGTYPE error, got: {}", err
    );
}

#[test]
fn test_brpop_sync_timeout() {
    // Empty list - should timeout and return None
    let db = Db::open_memory().unwrap();

    let start = std::time::Instant::now();
    let result = db.brpop_sync(&["emptylist"], 0.2).unwrap();
    let elapsed = start.elapsed();

    assert!(result.is_none());
    // Should have waited at least ~200ms
    assert!(elapsed.as_millis() >= 180, "Should wait for timeout, elapsed: {:?}", elapsed);
}

// ========================================================================
// JSON Command Tests (Session 51)
// ========================================================================

#[test]
fn test_json_set_get_root() {
    let db = Db::open_memory().unwrap();

    // Set a simple JSON object at root
    assert!(db.json_set("mykey", "$", r#"{"name":"John","age":30}"#, false, false).unwrap());

    // Get entire document
    let result = db.json_get("mykey", &[]).unwrap().unwrap();
    assert!(result.contains("John"));
    assert!(result.contains("30"));
}

#[test]
fn test_json_set_get_various_types() {
    let db = Db::open_memory().unwrap();

    // String
    assert!(db.json_set("str", "$", r#""hello world""#, false, false).unwrap());
    assert_eq!(db.json_get("str", &[]).unwrap().unwrap(), r#""hello world""#);

    // Number (integer)
    assert!(db.json_set("int", "$", "42", false, false).unwrap());
    assert_eq!(db.json_get("int", &[]).unwrap().unwrap(), "42");

    // Number (float)
    assert!(db.json_set("float", "$", "3.14159", false, false).unwrap());
    assert_eq!(db.json_get("float", &[]).unwrap().unwrap(), "3.14159");

    // Boolean
    assert!(db.json_set("bool", "$", "true", false, false).unwrap());
    assert_eq!(db.json_get("bool", &[]).unwrap().unwrap(), "true");

    // Null
    assert!(db.json_set("null", "$", "null", false, false).unwrap());
    assert_eq!(db.json_get("null", &[]).unwrap().unwrap(), "null");

    // Array
    assert!(db.json_set("arr", "$", r#"[1,2,3,"four"]"#, false, false).unwrap());
    let arr = db.json_get("arr", &[]).unwrap().unwrap();
    assert!(arr.contains("["));
    assert!(arr.contains("four"));

    // Nested object
    assert!(db.json_set("nested", "$", r#"{"a":{"b":{"c":123}}}"#, false, false).unwrap());
    let nested = db.json_get("nested", &["$.a.b.c"]).unwrap().unwrap();
    assert_eq!(nested, "123");
}

#[test]
fn test_json_set_nested_path() {
    let db = Db::open_memory().unwrap();

    // Set root object first
    assert!(db.json_set("obj", "$", r#"{"user":{}}"#, false, false).unwrap());

    // Set nested field
    assert!(db.json_set("obj", "$.user.name", r#""Alice""#, false, false).unwrap());
    let name = db.json_get("obj", &["$.user.name"]).unwrap().unwrap();
    assert_eq!(name, r#""Alice""#);

    // Set another nested field
    assert!(db.json_set("obj", "$.user.age", "25", false, false).unwrap());
    let age = db.json_get("obj", &["$.user.age"]).unwrap().unwrap();
    assert_eq!(age, "25");

    // Verify full document
    let doc = db.json_get("obj", &[]).unwrap().unwrap();
    assert!(doc.contains("Alice"));
    assert!(doc.contains("25"));
}

#[test]
fn test_json_set_creates_path() {
    let db = Db::open_memory().unwrap();

    // Set nested path on non-existent key (should create empty object first)
    assert!(db.json_set("newobj", "$.a.b.c", "123", false, false).unwrap());
    let result = db.json_get("newobj", &["$.a.b.c"]).unwrap().unwrap();
    assert_eq!(result, "123");
}

#[test]
fn test_json_set_nx_option() {
    let db = Db::open_memory().unwrap();

    // NX: Set only if key doesn't exist
    assert!(db.json_set("nxkey", "$", r#"{"val":1}"#, true, false).unwrap());

    // Try to set again with NX - should fail
    assert!(!db.json_set("nxkey", "$", r#"{"val":2}"#, true, false).unwrap());

    // Verify original value
    let result = db.json_get("nxkey", &[]).unwrap().unwrap();
    assert!(result.contains("1"));
    assert!(!result.contains("2"));
}

#[test]
fn test_json_set_xx_option() {
    let db = Db::open_memory().unwrap();

    // XX: Set only if key exists - should fail on new key
    assert!(!db.json_set("xxkey", "$", r#"{"val":1}"#, false, true).unwrap());

    // Verify key doesn't exist
    assert!(db.json_get("xxkey", &[]).unwrap().is_none());

    // Create the key first
    assert!(db.json_set("xxkey", "$", r#"{"val":1}"#, false, false).unwrap());

    // Now XX should work
    assert!(db.json_set("xxkey", "$", r#"{"val":2}"#, false, true).unwrap());

    // Verify updated value
    let result = db.json_get("xxkey", &[]).unwrap().unwrap();
    assert!(result.contains("2"));
}

#[test]
fn test_json_get_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    // Get non-existent key
    assert!(db.json_get("nonexistent", &[]).unwrap().is_none());
}

#[test]
fn test_json_get_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());

    // Get non-existent path
    assert!(db.json_get("obj", &["$.b"]).unwrap().is_none());
    assert!(db.json_get("obj", &["$.a.b.c"]).unwrap().is_none());
}

#[test]
fn test_json_get_multiple_paths() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":{"d":3}}"#, false, false).unwrap());

    // Get multiple paths
    let result = db.json_get("obj", &["$.a", "$.b", "$.c.d"]).unwrap().unwrap();
    assert!(result.contains("1"));
    assert!(result.contains("2"));
    assert!(result.contains("3"));
}

#[test]
fn test_json_get_path_formats() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"foo":{"bar":42}}"#, false, false).unwrap());

    // Test different path formats
    assert_eq!(db.json_get("obj", &["$"]).unwrap().unwrap(), db.json_get("obj", &[]).unwrap().unwrap());
    assert_eq!(db.json_get("obj", &["$.foo.bar"]).unwrap().unwrap(), "42");
    assert_eq!(db.json_get("obj", &[".foo.bar"]).unwrap().unwrap(), "42");
}

#[test]
fn test_json_del_entire_key() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("delkey", "$", r#"{"a":1}"#, false, false).unwrap());
    assert!(db.json_get("delkey", &[]).unwrap().is_some());

    // Delete entire key
    assert_eq!(db.json_del("delkey", None).unwrap(), 1);

    // Verify key is gone
    assert!(db.json_get("delkey", &[]).unwrap().is_none());
}

#[test]
fn test_json_del_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":3}"#, false, false).unwrap());

    // Delete field b
    assert_eq!(db.json_del("obj", Some("$.b")).unwrap(), 1);

    // Verify b is gone but a and c remain
    let result = db.json_get("obj", &[]).unwrap().unwrap();
    assert!(result.contains("\"a\""));
    assert!(!result.contains("\"b\""));
    assert!(result.contains("\"c\""));
}

#[test]
fn test_json_del_nested_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":{"b":{"c":1,"d":2}}}"#, false, false).unwrap());

    // Delete nested field c
    assert_eq!(db.json_del("obj", Some("$.a.b.c")).unwrap(), 1);

    // Verify c is gone but d remains
    let result = db.json_get("obj", &["$.a.b"]).unwrap().unwrap();
    assert!(!result.contains("\"c\""));
    assert!(result.contains("\"d\""));
}

#[test]
fn test_json_del_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    // Delete non-existent key
    assert_eq!(db.json_del("nonexistent", None).unwrap(), 0);
}

#[test]
fn test_json_del_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());

    // Delete non-existent path
    assert_eq!(db.json_del("obj", Some("$.b")).unwrap(), 0);
}

#[test]
fn test_json_type_various_types() {
    let db = Db::open_memory().unwrap();

    // Object
    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());
    assert_eq!(db.json_type("obj", None).unwrap().unwrap(), "object");

    // Array
    assert!(db.json_set("arr", "$", "[1,2,3]", false, false).unwrap());
    assert_eq!(db.json_type("arr", None).unwrap().unwrap(), "array");

    // String
    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    assert_eq!(db.json_type("str", None).unwrap().unwrap(), "string");

    // Integer
    assert!(db.json_set("int", "$", "42", false, false).unwrap());
    assert_eq!(db.json_type("int", None).unwrap().unwrap(), "integer");

    // Float
    assert!(db.json_set("float", "$", "3.14", false, false).unwrap());
    assert_eq!(db.json_type("float", None).unwrap().unwrap(), "number");

    // Boolean
    assert!(db.json_set("bool", "$", "true", false, false).unwrap());
    assert_eq!(db.json_type("bool", None).unwrap().unwrap(), "boolean");

    // Null
    assert!(db.json_set("null", "$", "null", false, false).unwrap());
    assert_eq!(db.json_type("null", None).unwrap().unwrap(), "null");
}

#[test]
fn test_json_type_at_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("complex", "$", r#"{"str":"hello","num":42,"arr":[1,2],"obj":{"a":1},"bool":true,"null":null}"#, false, false).unwrap());

    assert_eq!(db.json_type("complex", Some("$.str")).unwrap().unwrap(), "string");
    assert_eq!(db.json_type("complex", Some("$.num")).unwrap().unwrap(), "integer");
    assert_eq!(db.json_type("complex", Some("$.arr")).unwrap().unwrap(), "array");
    assert_eq!(db.json_type("complex", Some("$.obj")).unwrap().unwrap(), "object");
    assert_eq!(db.json_type("complex", Some("$.bool")).unwrap().unwrap(), "boolean");
    assert_eq!(db.json_type("complex", Some("$.null")).unwrap().unwrap(), "null");
}

#[test]
fn test_json_type_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_type("nonexistent", None).unwrap().is_none());
}

#[test]
fn test_json_type_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());
    assert!(db.json_type("obj", Some("$.b")).unwrap().is_none());
}

#[test]
fn test_json_wrong_type_error() {
    let db = Db::open_memory().unwrap();

    // Set a string key
    db.set("strkey", b"hello", None).unwrap();

    // Try JSON operations on string key
    assert!(matches!(db.json_get("strkey", &[]), Err(KvError::WrongType)));
    assert!(matches!(db.json_set("strkey", "$", "123", false, false), Err(KvError::WrongType)));
    assert!(matches!(db.json_del("strkey", None), Err(KvError::WrongType)));
    assert!(matches!(db.json_type("strkey", None), Err(KvError::WrongType)));
}

#[test]
fn test_json_type_command_returns_rejson_rl() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("jsonkey", "$", r#"{"a":1}"#, false, false).unwrap());

    // TYPE command should return KeyType::Json for JSON keys
    let key_type = db.key_type("jsonkey").unwrap().unwrap();
    assert_eq!(key_type, KeyType::Json);
    // as_str() should return "ReJSON-RL"
    assert_eq!(key_type.as_str(), "ReJSON-RL");
}

#[test]
fn test_json_array_operations() {
    let db = Db::open_memory().unwrap();

    // Set an object with an array
    assert!(db.json_set("obj", "$", r#"{"items":[1, 2, 3]}"#, false, false).unwrap());

    // Get array from object
    let items = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert!(items.contains("1"));
    assert!(items.contains("2"));
    assert!(items.contains("3"));

    // Test array inside object with index access (using dot notation)
    assert!(db.json_set("obj2", "$", r#"{"data":{"values":[10,20,30]}}"#, false, false).unwrap());
    let values = db.json_get("obj2", &["$.data.values"]).unwrap().unwrap();
    assert!(values.contains("10"));

    // Modify nested field in object containing array
    assert!(db.json_set("obj", "$.items", "[4, 5, 6]", false, false).unwrap());
    let updated = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert!(updated.contains("4"));
    assert!(!updated.contains("1")); // original values should be gone
}

#[test]
fn test_json_complex_nested_structure() {
    let db = Db::open_memory().unwrap();

    let complex_json = r#"{
        "user": {
            "name": "John Doe",
            "age": 30,
            "email": "john@example.com",
            "addresses": [
                {"type": "home", "city": "NYC"},
                {"type": "work", "city": "Boston"}
            ],
            "metadata": {
                "created": "2024-01-01",
                "flags": {"active": true, "premium": false}
            }
        }
    }"#;

    assert!(db.json_set("user", "$", complex_json, false, false).unwrap());

    // Test various nested paths
    assert_eq!(db.json_get("user", &["$.user.name"]).unwrap().unwrap(), r#""John Doe""#);
    assert_eq!(db.json_get("user", &["$.user.age"]).unwrap().unwrap(), "30");

    // Get addresses array
    let addresses = db.json_get("user", &["$.user.addresses"]).unwrap().unwrap();
    assert!(addresses.contains("NYC"));
    assert!(addresses.contains("Boston"));

    // Deeply nested boolean
    let active = db.json_get("user", &["$.user.metadata.flags.active"]).unwrap().unwrap();
    assert_eq!(active, "true");
}

#[test]
fn test_json_update_overwrites() {
    let db = Db::open_memory().unwrap();

    // Set initial value
    assert!(db.json_set("key", "$", r#"{"a":1,"b":2}"#, false, false).unwrap());

    // Overwrite with different structure
    assert!(db.json_set("key", "$", r#"{"x":10}"#, false, false).unwrap());

    // Verify old fields are gone
    let result = db.json_get("key", &[]).unwrap().unwrap();
    assert!(!result.contains("\"a\""));
    assert!(!result.contains("\"b\""));
    assert!(result.contains("\"x\""));
    assert!(result.contains("10"));
}

#[test]
fn test_json_path_normalization() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"foo":{"bar":42}}"#, false, false).unwrap());

    // All these should return the same value
    let v1 = db.json_get("obj", &["$.foo.bar"]).unwrap().unwrap();
    let v2 = db.json_get("obj", &[".foo.bar"]).unwrap().unwrap();
    let v3 = db.json_get("obj", &["foo.bar"]).unwrap().unwrap();

    assert_eq!(v1, "42");
    assert_eq!(v2, "42");
    assert_eq!(v3, "42");
}

#[test]
fn test_json_empty_document() {
    let db = Db::open_memory().unwrap();

    // Empty object
    assert!(db.json_set("empty_obj", "$", "{}", false, false).unwrap());
    assert_eq!(db.json_get("empty_obj", &[]).unwrap().unwrap(), "{}");
    assert_eq!(db.json_type("empty_obj", None).unwrap().unwrap(), "object");

    // Empty array
    assert!(db.json_set("empty_arr", "$", "[]", false, false).unwrap());
    assert_eq!(db.json_get("empty_arr", &[]).unwrap().unwrap(), "[]");
    assert_eq!(db.json_type("empty_arr", None).unwrap().unwrap(), "array");
}

#[test]
fn test_json_special_characters() {
    let db = Db::open_memory().unwrap();

    // Test with special characters in strings
    let json_with_special = r#"{"msg":"Hello \"World\"!","path":"C:\\Users\\test","newline":"line1\nline2"}"#;
    assert!(db.json_set("special", "$", json_with_special, false, false).unwrap());

    let result = db.json_get("special", &["$.msg"]).unwrap().unwrap();
    assert!(result.contains("World"));
}

#[test]
fn test_json_unicode() {
    let db = Db::open_memory().unwrap();

    // Test with Unicode characters
    let unicode_json = r#"{"greeting":"你好世界","emoji":"🎉","name":"Müller"}"#;
    assert!(db.json_set("unicode", "$", unicode_json, false, false).unwrap());

    let greeting = db.json_get("unicode", &["$.greeting"]).unwrap().unwrap();
    assert!(greeting.contains("你好世界"));

    let emoji = db.json_get("unicode", &["$.emoji"]).unwrap().unwrap();
    assert!(emoji.contains("🎉"));
}

#[test]
fn test_json_large_numbers() {
    let db = Db::open_memory().unwrap();

    // Test with large numbers
    let large_json = r#"{"big_int":9223372036854775807,"small_int":-9223372036854775808,"big_float":1.7976931348623157e308}"#;
    assert!(db.json_set("numbers", "$", large_json, false, false).unwrap());

    assert_eq!(db.json_type("numbers", Some("$.big_int")).unwrap().unwrap(), "integer");
    assert_eq!(db.json_type("numbers", Some("$.big_float")).unwrap().unwrap(), "number");
}

#[test]
fn test_json_invalid_json_error() {
    let db = Db::open_memory().unwrap();

    // Invalid JSON should return error
    assert!(db.json_set("invalid", "$", "not valid json", false, false).is_err());
    assert!(db.json_set("invalid", "$", "{missing: quotes}", false, false).is_err());
    assert!(db.json_set("invalid", "$", "[1, 2,]", false, false).is_err());
}

#[test]
fn test_json_exists_and_del_interaction() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("key", "$", r#"{"a":1}"#, false, false).unwrap());

    // Key should exist
    assert!(db.exists(&["key"]).unwrap() == 1);

    // Delete the key via JSON.DEL
    assert_eq!(db.json_del("key", None).unwrap(), 1);

    // Key should not exist
    assert!(db.exists(&["key"]).unwrap() == 0);
}

#[test]
fn test_json_multiple_keys() {
    let db = Db::open_memory().unwrap();

    // Set multiple JSON keys
    for i in 0..10 {
        let json = format!(r#"{{"id":{},"name":"item{}"}}"#, i, i);
        assert!(db.json_set(&format!("item:{}", i), "$", &json, false, false).unwrap());
    }

    // Verify all keys
    for i in 0..10 {
        let result = db.json_get(&format!("item:{}", i), &["$.id"]).unwrap().unwrap();
        assert_eq!(result, i.to_string());
    }
}

#[test]
fn test_json_mget_basic() {
    let db = Db::open_memory().unwrap();

    // Set up test data
    assert!(db.json_set("user:1", "$", r#"{"name":"Alice","age":30}"#, false, false).unwrap());
    assert!(db.json_set("user:2", "$", r#"{"name":"Bob","age":25}"#, false, false).unwrap());
    assert!(db.json_set("user:3", "$", r#"{"name":"Charlie","age":35}"#, false, false).unwrap());

    // MGET names from all keys
    let results = db.json_mget(&["user:1", "user:2", "user:3"], "$.name").unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].as_ref().unwrap(), r#""Alice""#);
    assert_eq!(results[1].as_ref().unwrap(), r#""Bob""#);
    assert_eq!(results[2].as_ref().unwrap(), r#""Charlie""#);

    // MGET ages from all keys
    let age_results = db.json_mget(&["user:1", "user:2", "user:3"], "$.age").unwrap();
    assert_eq!(age_results[0].as_ref().unwrap(), "30");
    assert_eq!(age_results[1].as_ref().unwrap(), "25");
    assert_eq!(age_results[2].as_ref().unwrap(), "35");
}

#[test]
fn test_json_mget_with_missing_keys() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("key1", "$", r#"{"value":1}"#, false, false).unwrap());
    assert!(db.json_set("key3", "$", r#"{"value":3}"#, false, false).unwrap());

    // key2 doesn't exist
    let results = db.json_mget(&["key1", "key2", "key3"], "$.value").unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].as_ref().unwrap(), "1");
    assert!(results[1].is_none()); // key2 doesn't exist
    assert_eq!(results[2].as_ref().unwrap(), "3");
}

#[test]
fn test_json_mget_with_missing_paths() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj1", "$", r#"{"a":1}"#, false, false).unwrap());
    assert!(db.json_set("obj2", "$", r#"{"b":2}"#, false, false).unwrap());
    assert!(db.json_set("obj3", "$", r#"{"a":3}"#, false, false).unwrap());

    // Only obj1 and obj3 have $.a
    let results = db.json_mget(&["obj1", "obj2", "obj3"], "$.a").unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].as_ref().unwrap(), "1");
    assert!(results[1].is_none()); // obj2 doesn't have $.a
    assert_eq!(results[2].as_ref().unwrap(), "3");
}

#[test]
fn test_json_mget_root_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("k1", "$", r#"{"x":1}"#, false, false).unwrap());
    assert!(db.json_set("k2", "$", r#"{"y":2}"#, false, false).unwrap());

    // Get entire documents
    let results = db.json_mget(&["k1", "k2"], "$").unwrap();
    assert!(results[0].as_ref().unwrap().contains("\"x\":1"));
    assert!(results[1].as_ref().unwrap().contains("\"y\":2"));
}

#[test]
fn test_json_mget_single_key() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("single", "$", r#"{"val":42}"#, false, false).unwrap());

    let results = db.json_mget(&["single"], "$.val").unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].as_ref().unwrap(), "42");
}

#[test]
fn test_json_mset_basic() {
    let db = Db::open_memory().unwrap();

    // Set multiple key/path/value triplets
    let triplets = vec![
        ("user:1", "$", r#"{"name":"Alice"}"#),
        ("user:2", "$", r#"{"name":"Bob"}"#),
        ("user:3", "$", r#"{"name":"Charlie"}"#),
    ];
    db.json_mset(&triplets).unwrap();

    // Verify all were set
    assert_eq!(db.json_get("user:1", &["$.name"]).unwrap().unwrap(), r#""Alice""#);
    assert_eq!(db.json_get("user:2", &["$.name"]).unwrap().unwrap(), r#""Bob""#);
    assert_eq!(db.json_get("user:3", &["$.name"]).unwrap().unwrap(), r#""Charlie""#);
}

#[test]
fn test_json_mset_nested_paths() {
    let db = Db::open_memory().unwrap();

    // Create base objects first
    assert!(db.json_set("obj1", "$", r#"{"user":{}}"#, false, false).unwrap());
    assert!(db.json_set("obj2", "$", r#"{"user":{}}"#, false, false).unwrap());

    // Set nested paths with MSET
    let triplets = vec![
        ("obj1", "$.user.name", r#""Alice""#),
        ("obj2", "$.user.name", r#""Bob""#),
    ];
    db.json_mset(&triplets).unwrap();

    assert_eq!(db.json_get("obj1", &["$.user.name"]).unwrap().unwrap(), r#""Alice""#);
    assert_eq!(db.json_get("obj2", &["$.user.name"]).unwrap().unwrap(), r#""Bob""#);
}

#[test]
fn test_json_mset_overwrites() {
    let db = Db::open_memory().unwrap();

    // Set initial values
    assert!(db.json_set("key", "$", r#"{"old":"value"}"#, false, false).unwrap());

    // Overwrite with MSET
    let triplets = vec![("key", "$", r#"{"new":"value"}"#)];
    db.json_mset(&triplets).unwrap();

    let result = db.json_get("key", &[]).unwrap().unwrap();
    assert!(!result.contains("old"));
    assert!(result.contains("new"));
}

#[test]
fn test_json_mset_empty() {
    let db = Db::open_memory().unwrap();

    // Empty triplets should be a no-op
    let triplets: Vec<(&str, &str, &str)> = vec![];
    db.json_mset(&triplets).unwrap();
}

#[test]
fn test_json_mset_creates_new_keys() {
    let db = Db::open_memory().unwrap();

    // All keys are new
    let triplets = vec![
        ("new1", "$", r#"{"id":1}"#),
        ("new2", "$", r#"{"id":2}"#),
    ];
    db.json_mset(&triplets).unwrap();

    assert_eq!(db.json_get("new1", &["$.id"]).unwrap().unwrap(), "1");
    assert_eq!(db.json_get("new2", &["$.id"]).unwrap().unwrap(), "2");
}

#[test]
fn test_json_mset_mixed_new_and_existing() {
    let db = Db::open_memory().unwrap();

    // Create one key
    assert!(db.json_set("existing", "$", r#"{"val":0}"#, false, false).unwrap());

    // MSET with mix of new and existing
    let triplets = vec![
        ("existing", "$", r#"{"val":100}"#),
        ("brand_new", "$", r#"{"val":200}"#),
    ];
    db.json_mset(&triplets).unwrap();

    assert_eq!(db.json_get("existing", &["$.val"]).unwrap().unwrap(), "100");
    assert_eq!(db.json_get("brand_new", &["$.val"]).unwrap().unwrap(), "200");
}

// ========================================================================
// JSON Phase 3: Manipulation Command Tests
// ========================================================================

#[test]
fn test_json_merge_basic() {
    let db = Db::open_memory().unwrap();

    // Set initial document
    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2}"#, false, false).unwrap());

    // Merge new fields
    assert!(db.json_merge("obj", "$", r#"{"c":3,"d":4}"#).unwrap());

    let result = db.json_get("obj", &[]).unwrap().unwrap();
    assert!(result.contains("\"a\":1"));
    assert!(result.contains("\"b\":2"));
    assert!(result.contains("\"c\":3"));
    assert!(result.contains("\"d\":4"));
}

#[test]
fn test_json_merge_overwrite() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2}"#, false, false).unwrap());

    // Merge with overwriting field
    assert!(db.json_merge("obj", "$", r#"{"a":100}"#).unwrap());

    assert_eq!(db.json_get("obj", &["$.a"]).unwrap().unwrap(), "100");
    assert_eq!(db.json_get("obj", &["$.b"]).unwrap().unwrap(), "2");
}

#[test]
fn test_json_merge_delete_with_null() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":3}"#, false, false).unwrap());

    // Delete field b with null
    assert!(db.json_merge("obj", "$", r#"{"b":null}"#).unwrap());

    let result = db.json_get("obj", &[]).unwrap().unwrap();
    assert!(result.contains("\"a\":1"));
    assert!(!result.contains("\"b\""));
    assert!(result.contains("\"c\":3"));
}

#[test]
fn test_json_merge_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"name":"Alice","age":30}}"#, false, false).unwrap());

    // Merge at nested path
    assert!(db.json_merge("obj", "$.user", r#"{"city":"NYC"}"#).unwrap());

    assert_eq!(db.json_get("obj", &["$.user.name"]).unwrap().unwrap(), r#""Alice""#);
    assert_eq!(db.json_get("obj", &["$.user.city"]).unwrap().unwrap(), r#""NYC""#);
}

#[test]
fn test_json_merge_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let result = db.json_merge("nonexistent", "$", r#"{"a":1}"#);
    assert!(result.is_err());
}

#[test]
fn test_json_clear_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":3}"#, false, false).unwrap());

    let cleared = db.json_clear("obj", None).unwrap();
    assert_eq!(cleared, 1);

    assert_eq!(db.json_get("obj", &[]).unwrap().unwrap(), "{}");
}

#[test]
fn test_json_clear_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", "[1,2,3,4,5]", false, false).unwrap());

    let cleared = db.json_clear("arr", None).unwrap();
    assert_eq!(cleared, 1);

    assert_eq!(db.json_get("arr", &[]).unwrap().unwrap(), "[]");
}

#[test]
fn test_json_clear_nested_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"data":{"items":[1,2,3]}}"#, false, false).unwrap());

    let cleared = db.json_clear("obj", Some("$.data.items")).unwrap();
    assert_eq!(cleared, 1);

    assert_eq!(db.json_get("obj", &["$.data.items"]).unwrap().unwrap(), "[]");
}

#[test]
fn test_json_clear_already_empty() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("empty", "$", "{}", false, false).unwrap());

    let cleared = db.json_clear("empty", None).unwrap();
    assert_eq!(cleared, 0); // Already empty
}

#[test]
fn test_json_clear_noncontainer() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());

    let cleared = db.json_clear("str", None).unwrap();
    assert_eq!(cleared, 0); // Can't clear a string
}

#[test]
fn test_json_toggle_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"active":true}"#, false, false).unwrap());

    let result = db.json_toggle("obj", "$.active").unwrap();
    assert_eq!(result, vec![false]);

    assert_eq!(db.json_get("obj", &["$.active"]).unwrap().unwrap(), "false");

    // Toggle again
    let result = db.json_toggle("obj", "$.active").unwrap();
    assert_eq!(result, vec![true]);

    assert_eq!(db.json_get("obj", &["$.active"]).unwrap().unwrap(), "true");
}

#[test]
fn test_json_toggle_root_boolean() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("bool", "$", "false", false, false).unwrap());

    let result = db.json_toggle("bool", "$").unwrap();
    assert_eq!(result, vec![true]);

    assert_eq!(db.json_get("bool", &[]).unwrap().unwrap(), "true");
}

#[test]
fn test_json_toggle_non_boolean() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"val":42}"#, false, false).unwrap());

    let result = db.json_toggle("obj", "$.val");
    assert!(result.is_err()); // Can't toggle a number
}

#[test]
fn test_json_toggle_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"settings":{"enabled":false}}"#, false, false).unwrap());

    let result = db.json_toggle("obj", "$.settings.enabled").unwrap();
    assert_eq!(result, vec![true]);

    assert_eq!(db.json_get("obj", &["$.settings.enabled"]).unwrap().unwrap(), "true");
}

#[test]
fn test_json_numincrby_integer() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"count":10}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.count", 5.0).unwrap();
    assert_eq!(result, "15");

    assert_eq!(db.json_get("obj", &["$.count"]).unwrap().unwrap(), "15");
}

#[test]
fn test_json_numincrby_negative() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"val":100}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.val", -30.0).unwrap();
    assert_eq!(result, "70");
}

#[test]
fn test_json_numincrby_float() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"price":9.99}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.price", 0.01).unwrap();
    // Float arithmetic - should be close to 10.0
    let val: f64 = result.parse().unwrap();
    assert!((val - 10.0).abs() < 0.001);
}

#[test]
fn test_json_numincrby_root() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("num", "$", "42", false, false).unwrap());

    let result = db.json_numincrby("num", "$", 8.0).unwrap();
    assert_eq!(result, "50");
}

#[test]
fn test_json_numincrby_non_number() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"name":"Alice"}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.name", 1.0);
    assert!(result.is_err()); // Can't increment a string
}

#[test]
fn test_json_numincrby_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"stats":{"score":100}}"#, false, false).unwrap());

    let result = db.json_numincrby("obj", "$.stats.score", 50.0).unwrap();
    assert_eq!(result, "150");
}

// ========================================================================
// JSON Phase 4: String Command Tests
// ========================================================================

#[test]
fn test_json_strappend_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""Hello""#, false, false).unwrap());

    let new_len = db.json_strappend("str", None, r#"" World""#).unwrap();
    assert_eq!(new_len, 11); // "Hello World" = 11 chars

    assert_eq!(db.json_get("str", &[]).unwrap().unwrap(), r#""Hello World""#);
}

#[test]
fn test_json_strappend_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"greeting":"Hello"}"#, false, false).unwrap());

    let new_len = db.json_strappend("obj", Some("$.greeting"), r#"" World""#).unwrap();
    assert_eq!(new_len, 11);

    assert_eq!(db.json_get("obj", &["$.greeting"]).unwrap().unwrap(), r#""Hello World""#);
}

#[test]
fn test_json_strappend_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"name":"Alice"}}"#, false, false).unwrap());

    let new_len = db.json_strappend("obj", Some("$.user.name"), r#"" Smith""#).unwrap();
    assert_eq!(new_len, 11); // "Alice Smith"

    assert_eq!(db.json_get("obj", &["$.user.name"]).unwrap().unwrap(), r#""Alice Smith""#);
}

#[test]
fn test_json_strappend_empty_string() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""""#, false, false).unwrap());

    let new_len = db.json_strappend("str", None, r#""appended""#).unwrap();
    assert_eq!(new_len, 8);

    assert_eq!(db.json_get("str", &[]).unwrap().unwrap(), r#""appended""#);
}

#[test]
fn test_json_strappend_non_string() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("num", "$", "42", false, false).unwrap());

    let result = db.json_strappend("num", None, r#""text""#);
    assert!(result.is_err()); // Can't append to a number
}

#[test]
fn test_json_strappend_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let result = db.json_strappend("nonexistent", None, r#""text""#);
    assert!(result.is_err());
}

#[test]
fn test_json_strlen_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""Hello World""#, false, false).unwrap());

    let len = db.json_strlen("str", None).unwrap().unwrap();
    assert_eq!(len, 11);
}

#[test]
fn test_json_strlen_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"name":"Alice","city":"NYC"}"#, false, false).unwrap());

    let name_len = db.json_strlen("obj", Some("$.name")).unwrap().unwrap();
    assert_eq!(name_len, 5); // "Alice"

    let city_len = db.json_strlen("obj", Some("$.city")).unwrap().unwrap();
    assert_eq!(city_len, 3); // "NYC"
}

#[test]
fn test_json_strlen_empty_string() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("empty", "$", r#""""#, false, false).unwrap());

    let len = db.json_strlen("empty", None).unwrap().unwrap();
    assert_eq!(len, 0);
}

#[test]
fn test_json_strlen_nested() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"bio":"Software developer"}}"#, false, false).unwrap());

    let len = db.json_strlen("obj", Some("$.user.bio")).unwrap().unwrap();
    assert_eq!(len, 18); // "Software developer"
}

#[test]
fn test_json_strlen_non_string() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("num", "$", "42", false, false).unwrap());

    let result = db.json_strlen("num", None);
    assert!(result.is_err()); // Can't get length of a number
}

#[test]
fn test_json_strlen_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let len = db.json_strlen("nonexistent", None).unwrap();
    assert!(len.is_none());
}

#[test]
fn test_json_strlen_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":"test"}"#, false, false).unwrap());

    let len = db.json_strlen("obj", Some("$.b")).unwrap();
    assert!(len.is_none());
}

// --- JSON Array Command Tests ---

#[test]
fn test_json_arrappend_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    let new_len = db.json_arrappend("arr", "$", &["4", "5"]).unwrap();
    assert_eq!(new_len, 5);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,3,4,5]");
}

#[test]
fn test_json_arrappend_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"items":[1,2]}"#, false, false).unwrap());
    let new_len = db.json_arrappend("obj", "$.items", &["3"]).unwrap();
    assert_eq!(new_len, 3);

    let result = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,3]");
}

#[test]
fn test_json_arrappend_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrappend("str", "$", &["1"]);
    assert!(result.is_err());
}

#[test]
fn test_json_arrappend_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let result = db.json_arrappend("nonexistent", "$", &["1"]);
    assert!(result.is_err());
}

#[test]
fn test_json_arrindex_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,2,4]"#, false, false).unwrap());

    let idx = db.json_arrindex("arr", "$", "2", None, None).unwrap();
    assert_eq!(idx, 1);

    let idx = db.json_arrindex("arr", "$", "5", None, None).unwrap();
    assert_eq!(idx, -1);
}

#[test]
fn test_json_arrindex_with_bounds() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,2,4]"#, false, false).unwrap());

    // Find second occurrence of 2 by starting after first
    let idx = db.json_arrindex("arr", "$", "2", Some(2), None).unwrap();
    assert_eq!(idx, 3);

    // No match within range
    let idx = db.json_arrindex("arr", "$", "2", Some(0), Some(1)).unwrap();
    assert_eq!(idx, -1);
}

#[test]
fn test_json_arrindex_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"nums":[10,20,30]}"#, false, false).unwrap());
    let idx = db.json_arrindex("obj", "$.nums", "20", None, None).unwrap();
    assert_eq!(idx, 1);
}

#[test]
fn test_json_arrindex_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrindex("str", "$", r#""h""#, None, None);
    assert!(result.is_err());
}

#[test]
fn test_json_arrinsert_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    let new_len = db.json_arrinsert("arr", "$", 1, &["10", "20"]).unwrap();
    assert_eq!(new_len, 5);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,10,20,2,3]");
}

#[test]
fn test_json_arrinsert_negative_index() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    let new_len = db.json_arrinsert("arr", "$", -1, &["99"]).unwrap();
    assert_eq!(new_len, 4);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,99,3]");
}

#[test]
fn test_json_arrinsert_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"items":["a","c"]}"#, false, false).unwrap());
    let new_len = db.json_arrinsert("obj", "$.items", 1, &[r#""b""#]).unwrap();
    assert_eq!(new_len, 3);

    let result = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert_eq!(result, r#"["a","b","c"]"#);
}

#[test]
fn test_json_arrinsert_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("num", "$", "42", false, false).unwrap());
    let result = db.json_arrinsert("num", "$", 0, &["1"]);
    assert!(result.is_err());
}

#[test]
fn test_json_arrlen_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,4,5]"#, false, false).unwrap());
    let len = db.json_arrlen("arr", None).unwrap().unwrap();
    assert_eq!(len, 5);
}

#[test]
fn test_json_arrlen_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"items":["a","b","c"]}"#, false, false).unwrap());
    let len = db.json_arrlen("obj", Some("$.items")).unwrap().unwrap();
    assert_eq!(len, 3);
}

#[test]
fn test_json_arrlen_empty_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[]"#, false, false).unwrap());
    let len = db.json_arrlen("arr", None).unwrap().unwrap();
    assert_eq!(len, 0);
}

#[test]
fn test_json_arrlen_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrlen("str", None);
    assert!(result.is_err());
}

#[test]
fn test_json_arrlen_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let len = db.json_arrlen("nonexistent", None).unwrap();
    assert!(len.is_none());
}

#[test]
fn test_json_arrpop_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());

    // Pop last element (default)
    let popped = db.json_arrpop("arr", None, None).unwrap().unwrap();
    assert_eq!(popped, "3");

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2]");
}

#[test]
fn test_json_arrpop_with_index() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,4]"#, false, false).unwrap());

    // Pop first element
    let popped = db.json_arrpop("arr", Some("$"), Some(0)).unwrap().unwrap();
    assert_eq!(popped, "1");

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[2,3,4]");
}

#[test]
fn test_json_arrpop_negative_index() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3,4]"#, false, false).unwrap());

    // Pop second-to-last element
    let popped = db.json_arrpop("arr", Some("$"), Some(-2)).unwrap().unwrap();
    assert_eq!(popped, "3");

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,4]");
}

#[test]
fn test_json_arrpop_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"items":[10,20,30]}"#, false, false).unwrap());
    let popped = db.json_arrpop("obj", Some("$.items"), None).unwrap().unwrap();
    assert_eq!(popped, "30");

    let result = db.json_get("obj", &["$.items"]).unwrap().unwrap();
    assert_eq!(result, "[10,20]");
}

#[test]
fn test_json_arrpop_empty_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[]"#, false, false).unwrap());
    let popped = db.json_arrpop("arr", None, None).unwrap();
    assert!(popped.is_none());
}

#[test]
fn test_json_arrpop_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrpop("str", None, None);
    assert!(result.is_err());
}

#[test]
fn test_json_arrtrim_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[0,1,2,3,4,5]"#, false, false).unwrap());
    let new_len = db.json_arrtrim("arr", "$", 1, 3).unwrap();
    assert_eq!(new_len, 3);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[1,2,3]");
}

#[test]
fn test_json_arrtrim_negative_indices() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[0,1,2,3,4,5]"#, false, false).unwrap());
    // Keep last 3 elements (indices -3 to -1)
    let new_len = db.json_arrtrim("arr", "$", -3, -1).unwrap();
    assert_eq!(new_len, 3);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[3,4,5]");
}

#[test]
fn test_json_arrtrim_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"nums":[0,1,2,3,4]}"#, false, false).unwrap());
    let new_len = db.json_arrtrim("obj", "$.nums", 1, 2).unwrap();
    assert_eq!(new_len, 2);

    let result = db.json_get("obj", &["$.nums"]).unwrap().unwrap();
    assert_eq!(result, "[1,2]");
}

#[test]
fn test_json_arrtrim_out_of_bounds() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    // start > stop should empty the array
    let new_len = db.json_arrtrim("arr", "$", 5, 10).unwrap();
    assert_eq!(new_len, 0);

    let result = db.json_get("arr", &["$"]).unwrap().unwrap();
    assert_eq!(result, "[]");
}

#[test]
fn test_json_arrtrim_non_array() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_arrtrim("str", "$", 0, 2);
    assert!(result.is_err());
}

#[test]
fn test_json_arrtrim_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let result = db.json_arrtrim("nonexistent", "$", 0, 1);
    assert!(result.is_err());
}

// --- JSON Object Command Tests ---

#[test]
fn test_json_objkeys_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"name":"Alice","age":30,"city":"NYC"}"#, false, false).unwrap());
    let keys = db.json_objkeys("obj", None).unwrap().unwrap();
    assert_eq!(keys.len(), 3);
    assert!(keys.contains(&"name".to_string()));
    assert!(keys.contains(&"age".to_string()));
    assert!(keys.contains(&"city".to_string()));
}

#[test]
fn test_json_objkeys_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"name":"Bob","email":"bob@test.com"}}"#, false, false).unwrap());
    let keys = db.json_objkeys("obj", Some("$.user")).unwrap().unwrap();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&"name".to_string()));
    assert!(keys.contains(&"email".to_string()));
}

#[test]
fn test_json_objkeys_empty_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{}"#, false, false).unwrap());
    let keys = db.json_objkeys("obj", None).unwrap().unwrap();
    assert!(keys.is_empty());
}

#[test]
fn test_json_objkeys_non_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("arr", "$", r#"[1,2,3]"#, false, false).unwrap());
    let result = db.json_objkeys("arr", None);
    assert!(result.is_err());
}

#[test]
fn test_json_objkeys_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let keys = db.json_objkeys("nonexistent", None).unwrap();
    assert!(keys.is_none());
}

#[test]
fn test_json_objkeys_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());
    let keys = db.json_objkeys("obj", Some("$.b")).unwrap();
    assert!(keys.is_none());
}

#[test]
fn test_json_objlen_basic() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1,"b":2,"c":3}"#, false, false).unwrap());
    let len = db.json_objlen("obj", None).unwrap().unwrap();
    assert_eq!(len, 3);
}

#[test]
fn test_json_objlen_with_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"user":{"name":"Alice","age":25}}"#, false, false).unwrap());
    let len = db.json_objlen("obj", Some("$.user")).unwrap().unwrap();
    assert_eq!(len, 2);
}

#[test]
fn test_json_objlen_empty_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{}"#, false, false).unwrap());
    let len = db.json_objlen("obj", None).unwrap().unwrap();
    assert_eq!(len, 0);
}

#[test]
fn test_json_objlen_non_object() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("str", "$", r#""hello""#, false, false).unwrap());
    let result = db.json_objlen("str", None);
    assert!(result.is_err());
}

#[test]
fn test_json_objlen_nonexistent_key() {
    let db = Db::open_memory().unwrap();

    let len = db.json_objlen("nonexistent", None).unwrap();
    assert!(len.is_none());
}

#[test]
fn test_json_objlen_nonexistent_path() {
    let db = Db::open_memory().unwrap();

    assert!(db.json_set("obj", "$", r#"{"a":1}"#, false, false).unwrap());
    let len = db.json_objlen("obj", Some("$.b")).unwrap();
    assert!(len.is_none());
}

// Encryption tests (only run when encryption feature is enabled)
#[cfg(feature = "encryption")]
mod encryption_tests {
    use crate::db::*;
    use tempfile::NamedTempFile;

    #[test]
    fn test_encrypted_db_basic_operations() {
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap();

        // Create encrypted database
        let db = Db::open_encrypted(path, "test-password-123").unwrap();

        // Basic operations should work
        db.set("key1", b"value1", None).unwrap();
        db.set("key2", b"value2", None).unwrap();

        assert_eq!(db.get("key1").unwrap(), Some(b"value1".to_vec()));
        assert_eq!(db.get("key2").unwrap(), Some(b"value2".to_vec()));

        drop(db);

        // Reopen with same password should work
        let db2 = Db::open_encrypted(path, "test-password-123").unwrap();
        assert_eq!(db2.get("key1").unwrap(), Some(b"value1".to_vec()));
    }

    #[test]
    fn test_encrypted_db_wrong_password() {
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap();

        // Create encrypted database
        let db = Db::open_encrypted(path, "correct-password").unwrap();
        db.set("secret", b"data", None).unwrap();
        drop(db);

        // Try to open with wrong password - should fail during open
        // because the first PRAGMA after key setting tries to read encrypted data
        let result = Db::open_encrypted(path, "wrong-password");
        assert!(result.is_err(), "Opening with wrong password should fail");
    }

    #[test]
    fn test_encrypted_db_data_types() {
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap();

        let db = Db::open_encrypted(path, "secure-key").unwrap();

        // Test strings
        db.set("str", b"hello", None).unwrap();

        // Test hashes
        db.hset("hash", &[("field1", b"value1" as &[u8]), ("field2", b"value2" as &[u8])]).unwrap();

        // Test lists
        db.rpush("list", &[b"a" as &[u8], b"b" as &[u8], b"c" as &[u8]]).unwrap();

        // Verify data
        assert_eq!(db.get("str").unwrap(), Some(b"hello".to_vec()));
        assert_eq!(db.hget("hash", "field1").unwrap(), Some(b"value1".to_vec()));
        assert_eq!(db.llen("list").unwrap(), 3);
    }
}

// DbHooks tests
mod hooks_tests {
    use crate::db::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TestHooks {
        get_count: AtomicUsize,
        set_count: AtomicUsize,
        del_count: AtomicUsize,
    }

    impl TestHooks {
        fn new() -> Self {
            Self {
                get_count: AtomicUsize::new(0),
                set_count: AtomicUsize::new(0),
                del_count: AtomicUsize::new(0),
            }
        }
    }

    impl DbHooks for TestHooks {
        fn on_get(&self, _key: &str, _value: Option<&[u8]>) {
            self.get_count.fetch_add(1, Ordering::Relaxed);
        }

        fn on_set(&self, _key: &str, _value: &[u8]) {
            self.set_count.fetch_add(1, Ordering::Relaxed);
        }

        fn on_del(&self, _key: &str, _deleted: bool) {
            self.del_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn test_hooks_get_called() {
        let db = Db::open_memory().unwrap();
        let hooks = Arc::new(TestHooks::new());
        db.set_hooks(Some(hooks.clone()));

        db.set("key", b"value", None).unwrap();
        assert_eq!(hooks.set_count.load(Ordering::Relaxed), 1);

        db.get("key").unwrap();
        assert_eq!(hooks.get_count.load(Ordering::Relaxed), 1);

        db.get("nonexistent").unwrap();
        assert_eq!(hooks.get_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_hooks_del_called() {
        let db = Db::open_memory().unwrap();
        let hooks = Arc::new(TestHooks::new());
        db.set_hooks(Some(hooks.clone()));

        db.set("key1", b"v1", None).unwrap();
        db.set("key2", b"v2", None).unwrap();
        assert_eq!(hooks.set_count.load(Ordering::Relaxed), 2);

        db.del(&["key1", "nonexistent"]).unwrap();
        assert_eq!(hooks.del_count.load(Ordering::Relaxed), 2); // Both keys trigger hook
    }

    #[test]
    fn test_hooks_can_be_cleared() {
        let db = Db::open_memory().unwrap();
        let hooks = Arc::new(TestHooks::new());
        db.set_hooks(Some(hooks.clone()));

        db.set("key", b"value", None).unwrap();
        assert_eq!(hooks.set_count.load(Ordering::Relaxed), 1);

        // Clear hooks
        db.set_hooks(None);

        // This set should not increment the counter
        db.set("key2", b"value2", None).unwrap();
        assert_eq!(hooks.set_count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_hooks_no_overhead_when_none() {
        let db = Db::open_memory().unwrap();
        // No hooks set - operations should work normally
        db.set("key", b"value", None).unwrap();
        let val = db.get("key").unwrap();
        assert_eq!(val, Some(b"value".to_vec()));
        db.del(&["key"]).unwrap();
        assert_eq!(db.get("key").unwrap(), None);
    }
}

// Compression tests (API verification - actual compression requires extension file)
#[cfg(feature = "compression")]
mod compression_tests {
    use crate::db::*;

    #[test]
    fn test_compression_api_exists() {
        // Verify the API exists and compiles
        // We can't test actual compression without the extension file
        fn _assert_api_exists() {
            // This function just verifies the signature exists
            let _: fn(&str, &str) -> Result<Db> = Db::open_with_compression;
        }
    }
}
