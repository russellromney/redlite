//! List operations

use crate::db::Db;
use crate::error::KvError;
use crate::resp::RespValue;
use crate::types::ListDirection;

// --- List operations ---

pub(crate) fn cmd_lpush(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'lpush' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let values: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();

    match db.lpush(key, &values) {
        Ok(len) => RespValue::Integer(len),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_rpush(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'rpush' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let values: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();

    match db.rpush(key, &values) {
        Ok(len) => RespValue::Integer(len),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_lpop(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'lpop' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let count: Option<usize> = if args.len() == 2 {
        match std::str::from_utf8(&args[1])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(c) => Some(c),
            None => return RespValue::error("value is not an integer or out of range"),
        }
    } else {
        None
    };

    match db.lpop(key, count) {
        Ok(mut values) => {
            if args.len() == 1 {
                // Single pop - return single value or nil
                if values.is_empty() {
                    RespValue::null()
                } else {
                    RespValue::BulkString(Some(values.swap_remove(0)))
                }
            } else {
                // Count specified - return array
                if values.is_empty() {
                    RespValue::null()
                } else {
                    RespValue::Array(Some(
                        values
                            .into_iter()
                            .map(|v| RespValue::BulkString(Some(v)))
                            .collect(),
                    ))
                }
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_rpop(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() || args.len() > 2 {
        return RespValue::error("wrong number of arguments for 'rpop' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let count: Option<usize> = if args.len() == 2 {
        match std::str::from_utf8(&args[1])
            .ok()
            .and_then(|s| s.parse().ok())
        {
            Some(c) => Some(c),
            None => return RespValue::error("value is not an integer or out of range"),
        }
    } else {
        None
    };

    match db.rpop(key, count) {
        Ok(mut values) => {
            if args.len() == 1 {
                // Single pop - return single value or nil
                if values.is_empty() {
                    RespValue::null()
                } else {
                    RespValue::BulkString(Some(values.swap_remove(0)))
                }
            } else {
                // Count specified - return array
                if values.is_empty() {
                    RespValue::null()
                } else {
                    RespValue::Array(Some(
                        values
                            .into_iter()
                            .map(|v| RespValue::BulkString(Some(v)))
                            .collect(),
                    ))
                }
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) async fn cmd_blpop(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BLPOP key [key ...] timeout
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'blpop' command");
    }

    let timeout_arg = &args[args.len() - 1];
    let keys = &args[..args.len() - 1];

    let timeout: f64 = match std::str::from_utf8(timeout_arg)
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(t) => t,
        None => return RespValue::error("timeout is not a float or out of range"),
    };

    let key_strs: Vec<&str> = match keys
        .iter()
        .map(|k| std::str::from_utf8(k))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.blpop(&key_strs, timeout).await {
        Ok(Some((key, value))) => RespValue::Array(Some(vec![
            RespValue::BulkString(Some(key.into_bytes())),
            RespValue::BulkString(Some(value)),
        ])),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) async fn cmd_brpop(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BRPOP key [key ...] timeout
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'brpop' command");
    }

    let timeout_arg = &args[args.len() - 1];
    let keys = &args[..args.len() - 1];

    let timeout: f64 = match std::str::from_utf8(timeout_arg)
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(t) => t,
        None => return RespValue::error("timeout is not a float or out of range"),
    };

    let key_strs: Vec<&str> = match keys
        .iter()
        .map(|k| std::str::from_utf8(k))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.brpop(&key_strs, timeout).await {
        Ok(Some((key, value))) => RespValue::Array(Some(vec![
            RespValue::BulkString(Some(key.into_bytes())),
            RespValue::BulkString(Some(value)),
        ])),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_llen(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 1 {
        return RespValue::error("wrong number of arguments for 'llen' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.llen(key) {
        Ok(len) => RespValue::Integer(len),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_lrange(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'lrange' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let start: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let stop: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.lrange(key, start, stop) {
        Ok(values) => RespValue::Array(Some(
            values
                .into_iter()
                .map(|v| RespValue::BulkString(Some(v)))
                .collect(),
        )),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_lindex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'lindex' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let index: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.lindex(key, index) {
        Ok(value) => value.into(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_lset(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'lset' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let index: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.lset(key, index, &args[2]) {
        Ok(()) => RespValue::ok(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(KvError::NoSuchKey) => RespValue::error("no such key"),
        Err(KvError::OutOfRange) => RespValue::error("index out of range"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_ltrim(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'ltrim' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let start: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let stop: i64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    match db.ltrim(key, start, stop) {
        Ok(()) => RespValue::ok(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_lrem(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'lrem' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let count: i64 = match std::str::from_utf8(&args[1])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(i) => i,
        None => return RespValue::error("value is not an integer or out of range"),
    };

    let element = &args[2];

    match db.lrem(key, count, element) {
        Ok(removed) => RespValue::Integer(removed),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_linsert(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 4 {
        return RespValue::error("wrong number of arguments for 'linsert' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let position = match std::str::from_utf8(&args[1]) {
        Ok(p) => match p.to_uppercase().as_str() {
            "BEFORE" => true,
            "AFTER" => false,
            _ => return RespValue::error("syntax error"),
        },
        Err(_) => return RespValue::error("invalid position"),
    };

    let pivot = &args[2];
    let element = &args[3];

    match db.linsert(key, position, pivot, element) {
        Ok(length) => RespValue::Integer(length),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_lpushx(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'lpushx' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let values: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();

    match db.lpushx(key, &values) {
        Ok(length) => RespValue::Integer(length),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_rpushx(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'rpushx' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let values: Vec<&[u8]> = args[1..].iter().map(|v| v.as_slice()).collect();

    match db.rpushx(key, &values) {
        Ok(length) => RespValue::Integer(length),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_lpos(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'lpos' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let element = &args[1];

    // Parse options: RANK rank, COUNT count, MAXLEN maxlen
    let mut rank: Option<i64> = None;
    let mut count: Option<usize> = None;
    let mut maxlen: Option<usize> = None;

    let mut i = 2;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]).to_uppercase();
        match opt.as_str() {
            "RANK" => {
                if i + 1 >= args.len() {
                    return RespValue::error("syntax error");
                }
                i += 1;
                rank = match std::str::from_utf8(&args[i]).ok().and_then(|s| s.parse().ok()) {
                    Some(r) if r != 0 => Some(r),
                    _ => return RespValue::error("RANK can't be zero"),
                };
            }
            "COUNT" => {
                if i + 1 >= args.len() {
                    return RespValue::error("syntax error");
                }
                i += 1;
                count = match std::str::from_utf8(&args[i]).ok().and_then(|s| s.parse().ok()) {
                    Some(c) => Some(c),
                    None => return RespValue::error("value is not an integer or out of range"),
                };
            }
            "MAXLEN" => {
                if i + 1 >= args.len() {
                    return RespValue::error("syntax error");
                }
                i += 1;
                maxlen = match std::str::from_utf8(&args[i]).ok().and_then(|s| s.parse().ok()) {
                    Some(m) => Some(m),
                    None => return RespValue::error("value is not an integer or out of range"),
                };
            }
            _ => return RespValue::error("syntax error"),
        }
        i += 1;
    }

    match db.lpos(key, element, rank, count, maxlen) {
        Ok(positions) => {
            if count.is_some() {
                // Return array when COUNT is specified
                RespValue::Array(Some(
                    positions
                        .into_iter()
                        .map(RespValue::Integer)
                        .collect(),
                ))
            } else if positions.is_empty() {
                RespValue::null()
            } else {
                RespValue::Integer(positions[0])
            }
        }
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) fn cmd_lmove(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 4 {
        return RespValue::error("wrong number of arguments for 'lmove' command");
    }

    let source = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let destination = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let wherefrom = match String::from_utf8_lossy(&args[2]).to_uppercase().as_str() {
        "LEFT" => ListDirection::Left,
        "RIGHT" => ListDirection::Right,
        _ => return RespValue::error("syntax error"),
    };

    let whereto = match String::from_utf8_lossy(&args[3]).to_uppercase().as_str() {
        "LEFT" => ListDirection::Left,
        "RIGHT" => ListDirection::Right,
        _ => return RespValue::error("syntax error"),
    };

    match db.lmove(source, destination, wherefrom, whereto) {
        Ok(Some(element)) => RespValue::BulkString(Some(element)),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

pub(crate) async fn cmd_blmove(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout
    if args.len() != 5 {
        return RespValue::error("wrong number of arguments for 'blmove' command");
    }

    let source = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let destination = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let wherefrom = match String::from_utf8_lossy(&args[2]).to_uppercase().as_str() {
        "LEFT" => ListDirection::Left,
        "RIGHT" => ListDirection::Right,
        _ => return RespValue::error("syntax error"),
    };

    let whereto = match String::from_utf8_lossy(&args[3]).to_uppercase().as_str() {
        "LEFT" => ListDirection::Left,
        "RIGHT" => ListDirection::Right,
        _ => return RespValue::error("syntax error"),
    };

    let timeout: f64 = match std::str::from_utf8(&args[4])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(t) => t,
        None => return RespValue::error("timeout is not a float or out of range"),
    };

    if timeout < 0.0 {
        return RespValue::error("timeout is negative");
    }

    match db.blmove(source, destination, wherefrom, whereto, timeout).await {
        Ok(Some(element)) => RespValue::BulkString(Some(element)),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// RPOPLPUSH source destination — Deprecated alias for LMOVE source destination RIGHT LEFT
pub(crate) fn cmd_rpoplpush(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("wrong number of arguments for 'rpoplpush' command");
    }

    let source = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let destination = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.lmove(source, destination, ListDirection::Right, ListDirection::Left) {
        Ok(Some(element)) => RespValue::BulkString(Some(element)),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// BRPOPLPUSH source destination timeout — Blocking variant of RPOPLPUSH (deprecated)
pub(crate) async fn cmd_brpoplpush(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("wrong number of arguments for 'brpoplpush' command");
    }

    let source = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let destination = match std::str::from_utf8(&args[1]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let timeout: f64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(t) => t,
        None => return RespValue::error("timeout is not a float or out of range"),
    };

    if timeout < 0.0 {
        return RespValue::error("timeout is negative");
    }

    match db.blmove(source, destination, ListDirection::Right, ListDirection::Left, timeout).await {
        Ok(Some(element)) => RespValue::BulkString(Some(element)),
        Ok(None) => RespValue::null(),
        Err(KvError::WrongType) => RespValue::wrong_type(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

