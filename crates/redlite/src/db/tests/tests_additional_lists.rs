use crate::db::*;
use crate::types::ListDirection;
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

