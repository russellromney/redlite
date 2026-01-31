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

// ========================================================================
// Regression tests for bitmap audit fixes
// ========================================================================

// Regression: BITCOUNT BIT mode with very negative end should return 0 (not hang)
#[test]
fn test_regression_bitcount_bit_negative_end_no_hang() {
    let db = Db::open_memory().unwrap();
    db.set("key", &[0xFF, 0x0F], None).unwrap();

    // end=-100 on a 16-bit string: resolves to 16 + (-100) = -84, should return 0
    let count = db.bitcount_ex("key", Some(0), Some(-100), true).unwrap();
    assert_eq!(count, 0, "BITCOUNT BIT with very negative end should return 0");

    // end=-17 on a 16-bit string: resolves to 16 + (-17) = -1, should return 0
    let count = db.bitcount_ex("key", Some(0), Some(-17), true).unwrap();
    assert_eq!(count, 0, "BITCOUNT BIT with end resolving to -1 should return 0");
}

// Regression: BITCOUNT BIT mode with valid negative end still works correctly
#[test]
fn test_regression_bitcount_bit_valid_negative_end() {
    let db = Db::open_memory().unwrap();
    // 0xFF = 11111111, 0x0F = 00001111
    db.set("key", &[0xFF, 0x0F], None).unwrap();

    // end=-1 on 16-bit string: resolves to bit 15 (last bit)
    let count = db.bitcount_ex("key", Some(0), Some(-1), true).unwrap();
    assert_eq!(count, 12, "All 12 set bits counted with end=-1");

    // end=-5 on 16-bit string: resolves to bit 11
    let count = db.bitcount_ex("key", Some(0), Some(-5), true).unwrap();
    assert_eq!(count, 8, "Bits 0-11: 8 from first byte + 0 from high nibble of second byte");
}

// Regression: SETBIT WrongType on non-string key
#[test]
fn test_regression_setbit_wrongtype() {
    let db = Db::open_memory().unwrap();
    db.hset("hashkey", &[("field", b"value" as &[u8])]).unwrap();

    let result = db.setbit("hashkey", 0, true);
    assert!(result.is_err(), "SETBIT on hash key should return WrongType");
    let err_msg = format!("{}", result.unwrap_err());
    assert!(err_msg.contains("wrong type"), "Expected WrongType error, got: {}", err_msg);
}

// Regression: GETBIT WrongType on non-string key
#[test]
fn test_regression_getbit_wrongtype() {
    let db = Db::open_memory().unwrap();
    db.hset("hashkey", &[("field", b"value" as &[u8])]).unwrap();

    let result = db.getbit("hashkey", 0);
    assert!(result.is_err(), "GETBIT on hash key should return WrongType");
}

// Regression: BITFIELD overflow WRAP mode
#[test]
fn test_regression_bitfield_overflow_wrap() {
    use crate::types::{BitfieldEncoding, BitfieldOp, BitfieldOverflow};
    let db = Db::open_memory().unwrap();

    // Set u8 to 200, then INCRBY 100 with WRAP: should wrap around 256
    let ops = vec![
        BitfieldOp::Set {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0,
            value: 200,
        },
        BitfieldOp::Overflow { mode: BitfieldOverflow::Wrap },
        BitfieldOp::IncrBy {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0,
            increment: 100,
        },
    ];
    let results = db.bitfield("key", &ops).unwrap();
    assert_eq!(results.len(), 2); // SET returns old, INCRBY returns new
    assert_eq!(results[0], Some(0)); // old value was 0
    assert_eq!(results[1], Some(44)); // (200 + 100) % 256 = 44
}

// Regression: BITFIELD overflow SAT mode
#[test]
fn test_regression_bitfield_overflow_sat() {
    use crate::types::{BitfieldEncoding, BitfieldOp, BitfieldOverflow};
    let db = Db::open_memory().unwrap();

    let ops = vec![
        BitfieldOp::Set {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0,
            value: 200,
        },
        BitfieldOp::Overflow { mode: BitfieldOverflow::Sat },
        BitfieldOp::IncrBy {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0,
            increment: 100,
        },
    ];
    let results = db.bitfield("key", &ops).unwrap();
    assert_eq!(results[1], Some(255)); // saturates at max u8
}

// Regression: BITFIELD overflow FAIL mode
#[test]
fn test_regression_bitfield_overflow_fail() {
    use crate::types::{BitfieldEncoding, BitfieldOp, BitfieldOverflow};
    let db = Db::open_memory().unwrap();

    let ops = vec![
        BitfieldOp::Set {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0,
            value: 200,
        },
        BitfieldOp::Overflow { mode: BitfieldOverflow::Fail },
        BitfieldOp::IncrBy {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0,
            increment: 100,
        },
    ];
    let results = db.bitfield("key", &ops).unwrap();
    assert_eq!(results[1], None); // FAIL returns nil on overflow

    // Value should remain 200 (unchanged)
    let read_ops = vec![
        BitfieldOp::Get {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0,
        },
    ];
    let results = db.bitfield("key", &read_ops).unwrap();
    assert_eq!(results[0], Some(200));
}

// Regression: BITFIELD GET-only on nonexistent key returns zeros
#[test]
fn test_regression_bitfield_get_nonexistent() {
    use crate::types::{BitfieldEncoding, BitfieldOp};
    let db = Db::open_memory().unwrap();

    let ops = vec![
        BitfieldOp::Get {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0,
        },
        BitfieldOp::Get {
            encoding: BitfieldEncoding { signed: true, bits: 16 },
            offset: 8,
        },
    ];
    let results = db.bitfield("nokey", &ops).unwrap();
    assert_eq!(results, vec![Some(0), Some(0)], "GET on nonexistent key should return zeros");

    // Key should NOT have been created
    assert!(db.get("nokey").unwrap().is_none(), "GET-only BITFIELD should not create key");
}

// Regression: BITOP with expired source keys
#[test]
fn test_regression_bitop_expired_source() {
    let db = Db::open_memory().unwrap();

    db.set("key1", &[0xFF], None).unwrap();
    db.set("key2", &[0x0F], None).unwrap();

    // Expire key2
    db.pexpireat("key2", 1).unwrap();

    // key2 should be treated as empty (all zeros)
    let len = db.bitop("AND", "dest", &["key1", "key2"]).unwrap();
    assert_eq!(len, 1);
    let result = db.get("dest").unwrap().unwrap();
    assert_eq!(result, vec![0x00], "AND with expired key should act like AND with zeros");
}

// Regression: BITOP dest overwrites different type
#[test]
fn test_regression_bitop_dest_overwrites_type() {
    let db = Db::open_memory().unwrap();

    // Create dest as a hash
    db.hset("dest", &[("field", b"value" as &[u8])]).unwrap();
    db.set("src", &[0xFF], None).unwrap();

    // BITOP should overwrite the hash with a string
    let len = db.bitop("NOT", "dest", &["src"]).unwrap();
    assert_eq!(len, 1);

    let result = db.get("dest").unwrap().unwrap();
    assert_eq!(result, vec![0x00], "BITOP should overwrite hash key with string result");
}

// Regression: BITPOS BIT mode
#[test]
fn test_regression_bitpos_bit_mode() {
    let db = Db::open_memory().unwrap();
    // 0x00 = 00000000, 0x80 = 10000000
    db.set("key", &[0x00, 0x80], None).unwrap();

    // First 1-bit in BIT mode: should be at bit position 8 (MSB of second byte)
    let pos = db.bitpos("key", true, Some(0), Some(15), true).unwrap();
    assert_eq!(pos, 8, "First 1-bit should be at position 8");

    // First 0-bit in BIT mode starting from bit 8: should be at bit 9
    let pos = db.bitpos("key", false, Some(8), Some(15), true).unwrap();
    assert_eq!(pos, 9, "First 0-bit after position 8 should be at position 9");
}

// Regression: BITFIELD with #N (type-relative) offsets
#[test]
fn test_regression_bitfield_type_relative_offset() {
    use crate::types::{BitfieldEncoding, BitfieldOp};
    let db = Db::open_memory().unwrap();

    // SET three u8 values at positions #0, #1, #2 (bits 0, 8, 16)
    let ops = vec![
        BitfieldOp::Set {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0, // #0 * 8 = 0
            value: 10,
        },
        BitfieldOp::Set {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 8, // #1 * 8 = 8
            value: 20,
        },
        BitfieldOp::Set {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 16, // #2 * 8 = 16
            value: 30,
        },
    ];
    db.bitfield("key", &ops).unwrap();

    // Read them back
    let read_ops = vec![
        BitfieldOp::Get {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 0,
        },
        BitfieldOp::Get {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 8,
        },
        BitfieldOp::Get {
            encoding: BitfieldEncoding { signed: false, bits: 8 },
            offset: 16,
        },
    ];
    let results = db.bitfield("key", &read_ops).unwrap();
    assert_eq!(results, vec![Some(10), Some(20), Some(30)]);
}

// Regression: SETBIT on expired key creates fresh key
#[test]
fn test_regression_setbit_expired_key() {
    let db = Db::open_memory().unwrap();
    db.set("key", &[0xFF], None).unwrap();
    db.pexpireat("key", 1).unwrap(); // expire in the past

    // SETBIT on expired key should create a fresh key
    let old = db.setbit("key", 0, true).unwrap();
    assert_eq!(old, 0, "Expired key should be treated as empty, old bit should be 0");

    // Only bit 0 should be set
    assert_eq!(db.getbit("key", 0).unwrap(), 1);
    assert_eq!(db.getbit("key", 7).unwrap(), 0, "Other bits should be 0 in fresh key");
}

