//! Bitmap operations

use crate::db::Db;
use crate::error::KvError;
use crate::resp::RespValue;

// --- Bitmap operations ---

pub(crate) fn cmd_setbit(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'setbit' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let offset: u64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(o) => o,
        None => return RespValue::error("bit offset is not an integer or out of range"),
    };

    let value: bool = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
    {
        Some(0) => false,
        Some(1) => true,
        _ => return RespValue::error("bit is not an integer or out of range"),
    };

    match db.setbit(key, offset, value) {
        Ok(old) => RespValue::Integer(old),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_getbit(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'getbit' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let offset: u64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(o) => o,
        None => return RespValue::error("bit offset is not an integer or out of range"),
    };

    match db.getbit(key, offset) {
        Ok(bit) => RespValue::Integer(bit),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bitcount(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 4 {
        return RespValue::error("wrong number of arguments for 'bitcount' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    // Redis requires both start and end, or neither (args.len() == 2 is invalid)
    if args.len() == 2 {
        return RespValue::error("syntax error");
    }

    let (start, end) = if args.len() >= 3 {
        let start: i64 = match std::str::from_utf8(&args[1])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(s) => s,
            None => return RespValue::error("value is not an integer or out of range"),
        };
        let end: i64 = match std::str::from_utf8(&args[2])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(e) => e,
            None => return RespValue::error("value is not an integer or out of range"),
        };
        (Some(start), Some(end))
    } else {
        (None, None)
    };

    // Check for BIT/BYTE unit (Redis 7.0+)
    let use_bit_range = if args.len() == 4 {
        let unit = String::from_utf8_lossy(&args[3]).to_uppercase();
        match unit.as_str() {
            "BIT" => true,
            "BYTE" => false,
            _ => return RespValue::error("syntax error"),
        }
    } else {
        false
    };

    match db.bitcount_ex(key, start, end, use_bit_range) {
        Ok(count) => RespValue::Integer(count),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bitop(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'bitop' command");
    }

    let operation = match std::str::from_utf8(&args[0]) {
        Ok(op) => op,
        Err(_) => return RespValue::error("invalid operation"),
    };

    let destkey = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid destination key"),
    };

    let keys: Vec<&str> = args[2..]
        .iter()
        .filter_map(|a| std::str::from_utf8(a).ok())
        .collect();

    if keys.len() != args.len() - 2 {
        return RespValue::error("invalid key");
    }

    match db.bitop(operation, destkey, &keys) {
        Ok(len) => RespValue::Integer(len),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bitpos(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 || args.len() > 5 {
        return RespValue::error("wrong number of arguments for 'bitpos' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let bit: bool = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
    {
        Some(0) => false,
        Some(1) => true,
        _ => return RespValue::error("bit is not an integer or out of range"),
    };

    let start = if args.len() >= 3 {
        match std::str::from_utf8(&args[2]).ok().and_then(|s| s.parse().ok()) {
            Some(s) => Some(s),
            None => return RespValue::error("value is not an integer or out of range"),
        }
    } else {
        None
    };

    let end = if args.len() >= 4 {
        match std::str::from_utf8(&args[3]).ok().and_then(|s| s.parse().ok()) {
            Some(e) => Some(e),
            None => return RespValue::error("value is not an integer or out of range"),
        }
    } else {
        None
    };

    // Check for BIT/BYTE unit (Redis 7.0+)
    let use_bit_range = if args.len() >= 5 {
        let unit = String::from_utf8_lossy(&args[4]).to_uppercase();
        match unit.as_str() {
            "BIT" => true,
            "BYTE" => false,
            _ => return RespValue::error("syntax error"),
        }
    } else {
        false
    };

    match db.bitpos(key, bit, start, end, use_bit_range) {
        Ok(pos) => RespValue::Integer(pos),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_bitfield(db: &Db, args: &[Vec<u8>]) -> RespValue {
    use crate::types::{BitfieldEncoding, BitfieldOp, BitfieldOverflow};

    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'bitfield' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let mut ops = Vec::new();
    let mut i = 1;

    while i < args.len() {
        let subcmd = String::from_utf8_lossy(&args[i]).to_uppercase();
        match subcmd.as_str() {
            "GET" => {
                if i + 2 >= args.len() {
                    return RespValue::error("syntax error");
                }
                let encoding = match std::str::from_utf8(&args[i + 1]).ok().and_then(BitfieldEncoding::parse) {
                    Some(e) => e,
                    None => return RespValue::error("Invalid bitfield type. Use something like i8 u16 etc"),
                };
                let offset = match parse_bitfield_offset(&args[i + 2]) {
                    Some((o, true)) => o * encoding.bits as u64,
                    Some((o, false)) => o,
                    None => return RespValue::error("bit offset is not an integer or out of range"),
                };
                ops.push(BitfieldOp::Get { encoding, offset });
                i += 3;
            }
            "SET" => {
                if i + 3 >= args.len() {
                    return RespValue::error("syntax error");
                }
                let encoding = match std::str::from_utf8(&args[i + 1]).ok().and_then(BitfieldEncoding::parse) {
                    Some(e) => e,
                    None => return RespValue::error("Invalid bitfield type. Use something like i8 u16 etc"),
                };
                let offset = match parse_bitfield_offset(&args[i + 2]) {
                    Some((o, true)) => o * encoding.bits as u64,
                    Some((o, false)) => o,
                    None => return RespValue::error("bit offset is not an integer or out of range"),
                };
                let value: i64 = match std::str::from_utf8(&args[i + 3]).ok().and_then(|s| s.parse().ok()) {
                    Some(v) => v,
                    None => return RespValue::error("value is not an integer or out of range"),
                };
                ops.push(BitfieldOp::Set { encoding, offset, value });
                i += 4;
            }
            "INCRBY" => {
                if i + 3 >= args.len() {
                    return RespValue::error("syntax error");
                }
                let encoding = match std::str::from_utf8(&args[i + 1]).ok().and_then(BitfieldEncoding::parse) {
                    Some(e) => e,
                    None => return RespValue::error("Invalid bitfield type. Use something like i8 u16 etc"),
                };
                let offset = match parse_bitfield_offset(&args[i + 2]) {
                    Some((o, true)) => o * encoding.bits as u64,
                    Some((o, false)) => o,
                    None => return RespValue::error("bit offset is not an integer or out of range"),
                };
                let increment: i64 = match std::str::from_utf8(&args[i + 3]).ok().and_then(|s| s.parse().ok()) {
                    Some(v) => v,
                    None => return RespValue::error("value is not an integer or out of range"),
                };
                ops.push(BitfieldOp::IncrBy { encoding, offset, increment });
                i += 4;
            }
            "OVERFLOW" => {
                if i + 1 >= args.len() {
                    return RespValue::error("syntax error");
                }
                let mode_str = String::from_utf8_lossy(&args[i + 1]).to_uppercase();
                let mode = match mode_str.as_str() {
                    "WRAP" => BitfieldOverflow::Wrap,
                    "SAT" => BitfieldOverflow::Sat,
                    "FAIL" => BitfieldOverflow::Fail,
                    _ => return RespValue::error("Invalid OVERFLOW type (should be one of WRAP, SAT, FAIL)"),
                };
                ops.push(BitfieldOp::Overflow { mode });
                i += 2;
            }
            _ => return RespValue::error("syntax error"),
        }
    }

    match db.bitfield(key, &ops) {
        Ok(results) => {
            let items: Vec<RespValue> = results
                .into_iter()
                .map(|r| match r {
                    Some(v) => RespValue::Integer(v),
                    None => RespValue::BulkString(None),
                })
                .collect();
            RespValue::Array(Some(items))
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// BITFIELD_RO — read-only variant of BITFIELD (rejects SET, INCRBY, OVERFLOW)
pub(crate) fn cmd_bitfield_ro(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // Scan args for write subcommands - reject if found
    for arg in args.iter().skip(1) {
        let s = String::from_utf8_lossy(arg).to_uppercase();
        if s == "SET" || s == "INCRBY" || s == "OVERFLOW" {
            return RespValue::error("ERR BITFIELD_RO only supports the GET subcommand");
        }
    }
    // Delegate to existing cmd_bitfield
    cmd_bitfield(db, args)
}

/// Parse bitfield offset: either a plain number or "#<number>" (type-width-based)
/// Returns (raw_offset, is_type_relative) — caller must multiply by encoding.bits when is_type_relative is true.
fn parse_bitfield_offset(arg: &[u8]) -> Option<(u64, bool)> {
    let s = std::str::from_utf8(arg).ok()?;
    if let Some(rest) = s.strip_prefix('#') {
        // '#N' means N * encoding_width — caller multiplies by encoding.bits
        Some((rest.parse().ok()?, true))
    } else {
        Some((s.parse().ok()?, false))
    }
}

