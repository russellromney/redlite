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
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'bitcount' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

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

    match db.bitcount(key, start, end) {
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

