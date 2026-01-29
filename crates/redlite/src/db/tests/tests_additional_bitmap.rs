use crate::db::*;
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

// --- Phase 14.2: BITCOUNT BIT/BYTE unit regression tests ---

#[test]
fn test_bitcount_byte_unit() {
    let db = Db::open_memory().unwrap();

    // 0xFF = 8 bits set, 0x0F = 4 bits set, 0x00 = 0 bits set
    db.set("key", &[0xFF, 0x0F, 0x00], None).unwrap();

    // BYTE mode (default): count bits in byte range
    assert_eq!(db.bitcount_ex("key", Some(0), Some(0), false).unwrap(), 8); // first byte
    assert_eq!(db.bitcount_ex("key", Some(1), Some(1), false).unwrap(), 4); // second byte
    assert_eq!(db.bitcount_ex("key", Some(2), Some(2), false).unwrap(), 0); // third byte
    assert_eq!(db.bitcount_ex("key", Some(0), Some(2), false).unwrap(), 12); // all bytes
}

#[test]
fn test_bitcount_bit_unit() {
    let db = Db::open_memory().unwrap();

    // 0xFF = 11111111, 0x0F = 00001111
    db.set("key", &[0xFF, 0x0F], None).unwrap();

    // BIT mode: count bits in bit range
    // Bits 0-7 are the first byte (all 1s)
    assert_eq!(db.bitcount_ex("key", Some(0), Some(7), true).unwrap(), 8);
    // Bits 8-11 are the high nibble of second byte (0000)
    assert_eq!(db.bitcount_ex("key", Some(8), Some(11), true).unwrap(), 0);
    // Bits 12-15 are the low nibble of second byte (1111)
    assert_eq!(db.bitcount_ex("key", Some(12), Some(15), true).unwrap(), 4);
    // All bits
    assert_eq!(db.bitcount_ex("key", Some(0), Some(15), true).unwrap(), 12);
}

// --- Phase 14.5: Bitmap behavioral divergence regression tests ---

#[test]
fn test_setbit_max_offset_limit() {
    let db = Db::open_memory().unwrap();

    // Offset 2^32-1 should work (or at least not crash)
    // Offset > 2^32-1 should error
    let result = db.setbit("key", 4_294_967_296, true);
    assert!(result.is_err(), "SETBIT offset > 2^32-1 should error");
}

#[test]
fn test_getbit_max_offset_limit() {
    let db = Db::open_memory().unwrap();

    let result = db.getbit("key", 4_294_967_296);
    assert!(result.is_err(), "GETBIT offset > 2^32-1 should error");
}

#[test]
fn test_bitop_not_key_count_error_priority() {
    let db = Db::open_memory().unwrap();

    // BITOP NOT with wrong type key should error about key count FIRST
    // (not read the wrong-type key and then error about type)
    db.sadd("setkey", &[b"member".as_slice()]).unwrap();

    let result = db.bitop("NOT", "dest", &["setkey", "key2"]);
    assert!(result.is_err());
    let err = result.unwrap_err();
    // Should be about key count, not wrong type
    assert!(!matches!(err, KvError::WrongType), "Should error about key count before checking types");
}

