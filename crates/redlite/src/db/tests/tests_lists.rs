use crate::db::*;
use super::{cleanup_db, temp_db_path};
// --- Session 7: List operation tests (memory mode) ---

#[test]
fn test_lpush_rpush() {
    let db = Db::open_memory().unwrap();

    // LPUSH creates new list
    assert_eq!(db.lpush("mylist", &[b"a"]).unwrap(), 1);
    assert_eq!(db.lpush("mylist", &[b"b"]).unwrap(), 2);
    assert_eq!(db.lpush("mylist", &[b"c", b"d"]).unwrap(), 4);

    // List should be: d, c, b, a
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(
        items,
        vec![b"d".to_vec(), b"c".to_vec(), b"b".to_vec(), b"a".to_vec()]
    );

    // RPUSH appends to end
    assert_eq!(db.rpush("mylist", &[b"e", b"f"]).unwrap(), 6);

    // List should be: d, c, b, a, e, f
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items.len(), 6);
    assert_eq!(items[0], b"d".to_vec());
    assert_eq!(items[5], b"f".to_vec());
}

#[test]
fn test_lpush_creates_list() {
    let db = Db::open_memory().unwrap();

    // RPUSH on non-existent key creates new list
    assert_eq!(db.rpush("newlist", &[b"first", b"second"]).unwrap(), 2);
    assert_eq!(db.llen("newlist").unwrap(), 2);
}

#[test]
fn test_lpop_rpop() {
    let db = Db::open_memory().unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c", b"d"]).unwrap();

    // LPOP single element
    let popped = db.lpop("mylist", None).unwrap();
    assert_eq!(popped, vec![b"a".to_vec()]);
    assert_eq!(db.llen("mylist").unwrap(), 3);

    // RPOP single element
    let popped = db.rpop("mylist", None).unwrap();
    assert_eq!(popped, vec![b"d".to_vec()]);
    assert_eq!(db.llen("mylist").unwrap(), 2);

    // LPOP with count
    let popped = db.lpop("mylist", Some(2)).unwrap();
    assert_eq!(popped, vec![b"b".to_vec(), b"c".to_vec()]);
    assert_eq!(db.llen("mylist").unwrap(), 0);
}

#[test]
fn test_pop_empty_list() {
    let db = Db::open_memory().unwrap();

    // Pop from non-existent list
    let popped = db.lpop("nonexistent", None).unwrap();
    assert!(popped.is_empty());

    let popped = db.rpop("nonexistent", None).unwrap();
    assert!(popped.is_empty());
}

#[test]
fn test_pop_deletes_empty_list() {
    let db = Db::open_memory().unwrap();

    db.rpush("mylist", &[b"only"]).unwrap();
    db.lpop("mylist", None).unwrap();

    // Key should be deleted
    assert_eq!(db.llen("mylist").unwrap(), 0);
    assert!(db.lindex("mylist", 0).unwrap().is_none());
}

#[test]
fn test_llen() {
    let db = Db::open_memory().unwrap();

    // Non-existent list
    assert_eq!(db.llen("nonexistent").unwrap(), 0);

    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();
    assert_eq!(db.llen("mylist").unwrap(), 3);
}

#[test]
fn test_lrange() {
    let db = Db::open_memory().unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c", b"d", b"e"]).unwrap();

    // Full range
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items.len(), 5);

    // Partial range
    let items = db.lrange("mylist", 1, 3).unwrap();
    assert_eq!(items, vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]);

    // Negative indices
    let items = db.lrange("mylist", -3, -1).unwrap();
    assert_eq!(items, vec![b"c".to_vec(), b"d".to_vec(), b"e".to_vec()]);

    // Out of bounds clamped
    let items = db.lrange("mylist", 0, 100).unwrap();
    assert_eq!(items.len(), 5);

    // Invalid range returns empty
    let items = db.lrange("mylist", 3, 1).unwrap();
    assert!(items.is_empty());
}

#[test]
fn test_lindex() {
    let db = Db::open_memory().unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();

    // Positive indices
    assert_eq!(db.lindex("mylist", 0).unwrap(), Some(b"a".to_vec()));
    assert_eq!(db.lindex("mylist", 1).unwrap(), Some(b"b".to_vec()));
    assert_eq!(db.lindex("mylist", 2).unwrap(), Some(b"c".to_vec()));

    // Negative indices
    assert_eq!(db.lindex("mylist", -1).unwrap(), Some(b"c".to_vec()));
    assert_eq!(db.lindex("mylist", -3).unwrap(), Some(b"a".to_vec()));

    // Out of bounds
    assert_eq!(db.lindex("mylist", 5).unwrap(), None);
    assert_eq!(db.lindex("mylist", -10).unwrap(), None);

    // Non-existent key
    assert_eq!(db.lindex("nonexistent", 0).unwrap(), None);
}

#[test]
fn test_lset() {
    let db = Db::open_memory().unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();

    // Set middle element
    db.lset("mylist", 1, b"B").unwrap();
    assert_eq!(db.lindex("mylist", 1).unwrap(), Some(b"B".to_vec()));

    // Set with negative index
    db.lset("mylist", -1, b"C").unwrap();
    assert_eq!(db.lindex("mylist", 2).unwrap(), Some(b"C".to_vec()));
}

#[test]
fn test_lset_errors() {
    let db = Db::open_memory().unwrap();

    // LSET on non-existent key
    let result = db.lset("nonexistent", 0, b"value");
    assert!(matches!(result, Err(KvError::NoSuchKey)));

    db.rpush("mylist", &[b"a"]).unwrap();

    // LSET out of range
    let result = db.lset("mylist", 5, b"value");
    assert!(matches!(result, Err(KvError::OutOfRange)));
}

#[test]
fn test_ltrim() {
    let db = Db::open_memory().unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c", b"d", b"e"]).unwrap();

    // Trim to middle
    db.ltrim("mylist", 1, 3).unwrap();
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]);
}

#[test]
fn test_ltrim_negative_indices() {
    let db = Db::open_memory().unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c", b"d", b"e"]).unwrap();

    // Trim using negative indices
    db.ltrim("mylist", 0, -2).unwrap();
    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(
        items,
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
    );
}

#[test]
fn test_ltrim_deletes_key() {
    let db = Db::open_memory().unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();

    // Trim to empty (invalid range)
    db.ltrim("mylist", 10, 20).unwrap();
    assert_eq!(db.llen("mylist").unwrap(), 0);
}

#[test]
fn test_ltrim_nonexistent() {
    let db = Db::open_memory().unwrap();

    // LTRIM on non-existent key is OK
    db.ltrim("nonexistent", 0, 1).unwrap();
}

#[test]
fn test_list_wrong_type() {
    let db = Db::open_memory().unwrap();

    // Create a string key
    db.set("mystring", b"value", None).unwrap();

    // Try list operations on string key - should fail
    assert!(matches!(
        db.lpush("mystring", &[b"a"]),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.rpush("mystring", &[b"a"]),
        Err(KvError::WrongType)
    ));
    assert!(matches!(db.lpop("mystring", None), Err(KvError::WrongType)));
    assert!(matches!(db.rpop("mystring", None), Err(KvError::WrongType)));
    assert!(matches!(db.llen("mystring"), Err(KvError::WrongType)));
    assert!(matches!(
        db.lrange("mystring", 0, -1),
        Err(KvError::WrongType)
    ));
    assert!(matches!(db.lindex("mystring", 0), Err(KvError::WrongType)));
    assert!(matches!(
        db.lset("mystring", 0, b"a"),
        Err(KvError::WrongType)
    ));
    assert!(matches!(
        db.ltrim("mystring", 0, 1),
        Err(KvError::WrongType)
    ));
}

#[test]
fn test_list_binary_data() {
    let db = Db::open_memory().unwrap();

    let binary = vec![0u8, 1, 2, 255, 254];
    db.rpush("mylist", &[&binary[..]]).unwrap();

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items[0], binary);
}

// --- Session 7: Disk tests for list operations ---

#[test]
fn test_disk_lpush_rpush() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.lpush("mylist", &[b"c", b"b", b"a"]).unwrap();
    db.rpush("mylist", &[b"d", b"e"]).unwrap();

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items.len(), 5);
    assert_eq!(items[0], b"a".to_vec());
    assert_eq!(items[4], b"e".to_vec());

    cleanup_db(&path);
}

#[test]
fn test_disk_lpop_rpop() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c", b"d"]).unwrap();

    let l = db.lpop("mylist", Some(2)).unwrap();
    assert_eq!(l, vec![b"a".to_vec(), b"b".to_vec()]);

    let r = db.rpop("mylist", Some(1)).unwrap();
    assert_eq!(r, vec![b"d".to_vec()]);

    assert_eq!(db.llen("mylist").unwrap(), 1);

    cleanup_db(&path);
}

#[test]
fn test_disk_lrange_lindex() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c", b"d", b"e"]).unwrap();

    let range = db.lrange("mylist", 1, 3).unwrap();
    assert_eq!(range, vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]);

    assert_eq!(db.lindex("mylist", 2).unwrap(), Some(b"c".to_vec()));
    assert_eq!(db.lindex("mylist", -1).unwrap(), Some(b"e".to_vec()));

    cleanup_db(&path);
}

#[test]
fn test_disk_lset() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c"]).unwrap();
    db.lset("mylist", 1, b"B").unwrap();

    assert_eq!(db.lindex("mylist", 1).unwrap(), Some(b"B".to_vec()));

    cleanup_db(&path);
}

#[test]
fn test_disk_ltrim() {
    let path = temp_db_path();
    let db = Db::open(&path).unwrap();

    db.rpush("mylist", &[b"a", b"b", b"c", b"d", b"e"]).unwrap();
    db.ltrim("mylist", 1, -2).unwrap();

    let items = db.lrange("mylist", 0, -1).unwrap();
    assert_eq!(items, vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]);

    cleanup_db(&path);
}

#[test]
fn test_disk_list_persistence() {
    let path = temp_db_path();

    // Create list and close
    {
        let db = Db::open(&path).unwrap();
        db.rpush("mylist", &[b"persisted"]).unwrap();
    }

    // Reopen and verify
    {
        let db = Db::open(&path).unwrap();
        let items = db.lrange("mylist", 0, -1).unwrap();
        assert_eq!(items, vec![b"persisted".to_vec()]);
    }

    cleanup_db(&path);
}

// --- Phase 14.3: Redis compatibility regression tests ---

#[test]
fn test_lmove_atomicity() {
    use crate::db::ListDirection;
    let db = Db::open_memory().unwrap();

    // Set up source list
    db.rpush("source", &[b"a", b"b", b"c"]).unwrap();

    // LMOVE should atomically move element
    let result = db.lmove("source", "dest", ListDirection::Left, ListDirection::Right).unwrap();
    assert_eq!(result, Some(b"a".to_vec()));

    // Source should have 2 elements
    assert_eq!(db.llen("source").unwrap(), 2);

    // Dest should have 1 element
    assert_eq!(db.llen("dest").unwrap(), 1);

    // Move to same list (rotate)
    db.rpush("rotate", &[b"1", b"2", b"3"]).unwrap();
    let result = db.lmove("rotate", "rotate", ListDirection::Left, ListDirection::Right).unwrap();
    assert_eq!(result, Some(b"1".to_vec()));
    let items = db.lrange("rotate", 0, -1).unwrap();
    assert_eq!(items, vec![b"2".to_vec(), b"3".to_vec(), b"1".to_vec()]);
}

